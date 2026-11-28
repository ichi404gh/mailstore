defmodule Mailstore.Imap.LifecycleTest do
  @moduledoc """
  Start: the listeners open only after the directory has loaded. Shutdown (`Imap.drain/1`,
  run by the application on SIGTERM): the listeners close, clients get BYE between
  commands, a command in flight completes.
  """
  use Mailstore.DataCase, async: false
  alias Mailstore.Imap

  setup do
    account_fixture("bob@acme.test", password: "secret")

    on_exit(fn ->
      set_directory_loaded(true)
      if Imap.listening?(), do: :ok, else: restart_imap()
      :ok = Imap.await_listening()
    end)

    :ok
  end

  # What a node sees right after start: `Directory.Cache` has not finished its first load.
  @loaded {Mailstore.Directory.Cache, :loaded}
  defp set_directory_loaded(value), do: :persistent_term.put(@loaded, value)

  defp restart_imap do
    :ok = Supervisor.terminate_child(Mailstore.Supervisor, Imap)
    {:ok, _} = Supervisor.restart_child(Mailstore.Supervisor, Imap)
  end

  describe "start" do
    test "the listeners open once the directory has loaded" do
      set_directory_loaded(false)
      restart_imap()
      Process.sleep(300)
      refute Imap.listening?()

      set_directory_loaded(true)
      assert :ok = Imap.await_listening(1_000)
      connect() |> :gen_tcp.close()
    end

    test "a drain while the directory is loading keeps the listeners closed" do
      set_directory_loaded(false)
      restart_imap()

      assert Imap.drain() == 0
      set_directory_loaded(true)
      Process.sleep(300)
      refute Imap.listening?()
    end
  end

  defp connect(port \\ Imap.port()) do
    {:ok, sock} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])
    assert {:ok, "* OK" <> _} = :gen_tcp.recv(sock, 0, 2_000)
    sock
  end

  defp command(sock, line, done) do
    :ok = :gen_tcp.send(sock, line)
    recv_until(sock, done)
  end

  # Replies may arrive split or merged; read until `done` appears.
  defp recv_until(sock, done, acc \\ "") do
    if String.contains?(acc, done) do
      acc
    else
      {:ok, data} = :gen_tcp.recv(sock, 0, 2_000)
      recv_until(sock, done, acc <> data)
    end
  end

  defp logged_in do
    sock = connect()
    command(sock, "a1 LOGIN bob@acme.test secret\r\n", "a1 OK")
    sock
  end

  test "a client in IDLE gets BYE, the listener stops accepting" do
    sock = logged_in()
    command(sock, "a2 SELECT INBOX\r\n", "a2 OK")
    command(sock, "a3 IDLE\r\n", "+ idling")
    port = Imap.port()

    assert Imap.drain() == 0
    assert {:ok, "* BYE Server shutting down\r\n"} = :gen_tcp.recv(sock, 0, 2_000)
    assert {:error, :closed} = :gen_tcp.recv(sock, 0, 2_000)
    assert {:error, :econnrefused} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary])
    assert Imap.connection_count() == 0
  end

  test "a half-sent command completes before BYE" do
    sock = logged_in()
    :ok = :gen_tcp.send(sock, "a2 APPEND INBOX {5}\r\n")
    assert {:ok, "+ " <> _} = :gen_tcp.recv(sock, 0, 2_000)

    drain = Task.async(fn -> Imap.drain() end)
    # the drain request has arrived, but the literal is not complete: no BYE yet
    assert {:error, :timeout} = :gen_tcp.recv(sock, 0, 200)

    :ok = :gen_tcp.send(sock, "hello\r\n")
    reply = recv_until(sock, "* BYE")

    assert reply =~
             ~r/^a2 OK \[APPENDUID \d+ 1\] APPEND completed\r\n\* BYE Server shutting down\r\n$/

    assert {:error, :closed} = :gen_tcp.recv(sock, 0, 2_000)
    assert Task.await(drain) == 0
  end

  test "requests are spread over the window, every connection gets BYE" do
    socks = for _ <- 1..6, do: connect()
    started = System.monotonic_time(:millisecond)

    assert Imap.drain(spread: 300, timeout: 2_000) == 0
    assert System.monotonic_time(:millisecond) - started >= 250

    for sock <- socks do
      assert {:ok, "* BYE Server shutting down\r\n"} = :gen_tcp.recv(sock, 0, 2_000)
    end
  end

  test "a client stuck inside a command is left after the timeout" do
    sock = logged_in()
    :ok = :gen_tcp.send(sock, "a2 NO")

    assert Imap.drain(timeout: 200) == 1
    assert {:error, :timeout} = :gen_tcp.recv(sock, 0, 100)
    :gen_tcp.close(sock)
  end

  test "the PROXY listener closes too" do
    port = Imap.proxy_port()
    assert Imap.drain() == 0
    assert {:error, :econnrefused} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary])
  end
end
