defmodule Mailstore.Imap.ProxyProtocolTest do
  @moduledoc "The listener HAProxy connects to: PROXY protocol header first, then IMAP."
  use Mailstore.DataCase, async: false

  import ExUnit.CaptureLog
  alias Mailstore.Imap

  doctest Imap, only: [parse_cidr: 1]

  setup do
    test_pid = self()
    id = {:proxy_test, make_ref()}

    :telemetry.attach(
      id,
      [:mailstore, :imap, :connection, :open],
      fn _, _, meta, _ -> send(test_pid, {:opened, meta.client}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(id) end)
    :ok
  end

  defp connect do
    {:ok, sock} =
      :gen_tcp.connect(~c"127.0.0.1", Imap.proxy_port(), [:binary, active: false])

    sock
  end

  test "the client address comes from the PROXY header, then IMAP works as usual" do
    account_fixture("bob@acme.test", password: "secret")
    sock = connect()
    :ok = :gen_tcp.send(sock, "PROXY TCP4 203.0.113.7 10.0.0.1 51234 993\r\n")
    assert {:ok, "* OK" <> _} = :gen_tcp.recv(sock, 0, 2_000)
    assert_receive {:opened, {203, 0, 113, 7}}

    :ok = :gen_tcp.send(sock, "a1 LOGIN bob@acme.test secret\r\n")
    assert {:ok, "a1 OK" <> _} = :gen_tcp.recv(sock, 0, 2_000)
    :gen_tcp.close(sock)
  end

  test "a connection without a PROXY header is closed" do
    sock = connect()
    :ok = :gen_tcp.send(sock, "a1 CAPABILITY\r\n")
    assert {:error, :closed} = :gen_tcp.recv(sock, 0, 2_000)
    refute_receive {:opened, _}
  end

  test "a PROXY header from a peer outside trusted_proxies is not read" do
    ref = Imap.ProxyListener
    opts = :ranch.get_transport_options(ref)
    :ok = :ranch.set_transport_options(ref, %{opts | trusted_proxies: [{{10, 0, 0, 0}, 8}]})
    on_exit(fn -> :ok = :ranch.set_transport_options(ref, opts) end)

    log =
      capture_log(fn ->
        sock = connect()
        :ok = :gen_tcp.send(sock, "PROXY TCP4 203.0.113.7 10.0.0.1 51234 993\r\n")
        assert {:error, :closed} = :gen_tcp.recv(sock, 0, 2_000)
      end)

    assert log =~ "untrusted peer"
    refute_receive {:opened, _}
  end

  test "the listeners bind the loopback address unless told otherwise" do
    assert {{127, 0, 0, 1}, _} = :ranch.get_addr(Imap.Listener)
    assert {{127, 0, 0, 1}, _} = :ranch.get_addr(Imap.ProxyListener)
  end

  describe "listener config" do
    defp opts(spec), do: spec.start |> elem(2) |> Enum.at(2)

    test "ip and trusted_proxies reach ranch; port nil turns the direct listener off" do
      [proxy] =
        Imap.listeners(
          ip: "10.0.0.11",
          port: nil,
          proxy_port: 1144,
          trusted_proxies: ["10.0.0.5", "10.0.1.0/24"]
        )

      assert %{trusted_proxies: [{{10, 0, 0, 5}, 32}, {{10, 0, 1, 0}, 24}]} = opts(proxy)
      assert opts(proxy).socket_opts[:ip] == {10, 0, 0, 11}
      assert opts(proxy).socket_opts[:port] == 1144
    end

    test "the direct listener has no trusted_proxies (it reads no header)" do
      [plain, _proxy] = Imap.listeners(port: 1143, proxy_port: 1144)
      refute Map.has_key?(opts(plain), :trusted_proxies)
      assert opts(plain).socket_opts[:ip] == {127, 0, 0, 1}
    end

    test "bad addresses and no listener at all fail at start" do
      for bad <- [[ip: "10.0.0"], [trusted_proxies: ["10.0.0.0/33"]], [trusted_proxies: ["x/8"]]] do
        assert_raise ArgumentError, fn -> Imap.listeners([port: 1143] ++ bad) end
      end

      assert_raise ArgumentError, fn -> Imap.listeners(port: nil, proxy_port: nil) end
    end
  end
end
