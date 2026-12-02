defmodule Mailstore.Imap.Connection do
  @moduledoc """
  One process per client connection (ranch protocol). Owns the socket, cuts commands
  out of the byte stream (`Framing`), hands them to `Session`, writes the replies.
  Also receives the account actor's pushes and its DOWN message.

  Memory: most connections sit in IDLE for ~30 minutes, so the process hibernates
  after `:hibernate_after` ms without messages (heap compacted to the minimum). The
  autologout is a timer message rather than a gen_server timeout, because a
  gen_server timeout disables `hibernate_after`.

  Drain (`Mailstore.Imap.drain/1` sends `:drain`): the connection says `* BYE` and closes
  between commands. With part of a command or a literal in the buffer it waits for the
  command to complete, runs it, and closes after the reply.

  Before LOGIN a connection gets `:login_timeout` ms in all (default 60 s, not extended
  by traffic) and small size caps (`Mailstore.Imap.Framing.limits/1`); the autologout
  starts with LOGIN.
  """
  @behaviour :ranch_protocol
  use GenServer, restart: :temporary

  alias Mailstore.Imap.{Framing, Session}

  @autologout :timer.minutes(31)
  @login_timeout :timer.seconds(60)

  # `{active, N}` instead of re-arming `{active, :once}` after every command: re-arming
  # makes the inet driver try a read right away, and when nothing is there it keeps the
  # freshly taken receive buffer while the connection idles. With `{active, N}` the
  # buffer is released as soon as the data is delivered. N bounds the mailbox if a
  # client floods us; we re-arm on `{:tcp_passive, socket}`.
  @active_n 100

  @impl :ranch_protocol
  def start_link(ref, transport, opts) do
    {:ok, :proc_lib.spawn_link(__MODULE__, :connect, [ref, transport, opts])}
  end

  @doc false
  # proc_lib entry point: handshake, greeting, then the gen_server loop; never returns.
  @spec connect(:ranch.ref(), module, keyword) :: no_return
  def connect(ref, transport, opts) do
    client =
      if Keyword.get(opts, :proxy_protocol, false), do: proxy_client(ref, transport), else: nil

    {:ok, socket} = :ranch.handshake(ref)
    client = client || peer(transport, socket)
    {ok, closed, error, passive} = transport.messages()
    :telemetry.execute([:mailstore, :imap, :connection, :open], %{count: 1}, %{client: client})
    # Long responses (FETCH of many messages) go out batch by batch, not all at the end.
    writer = fn out -> transport.send(socket, out) end

    state = %{
      socket: socket,
      transport: transport,
      tags: {ok, closed, error, passive},
      buffer: "",
      framing: Framing.new(),
      session: Session.new(client: client, writer: writer),
      actor: nil,
      actor_ref: nil,
      autologout: nil,
      draining: false,
      client: client,
      opened_at: System.monotonic_time()
    }

    transport.send(socket, Session.greeting())
    :ok = transport.setopts(socket, active: @active_n, mode: :binary)

    login_timer =
      Process.send_after(self(), :autologout, Keyword.get(opts, :login_timeout, @login_timeout))

    :gen_server.enter_loop(
      __MODULE__,
      [hibernate_after: Keyword.get(opts, :hibernate_after, 15_000)],
      %{state | autologout: login_timer}
    )
  end

  @impl true
  def init(_), do: {:stop, :use_start_link}

  # Crash reports and :sys.get_status/1 show the state and the last message: keep
  # client bytes (a LOGIN with its password, mail) out of them.
  @impl true
  def format_status(status) do
    status
    |> Map.replace_lazy(:state, &redact_state/1)
    |> Map.replace_lazy(:message, &redact_message/1)
  end

  defp redact_state(%{buffer: buffer} = st) do
    %{
      st
      | buffer: {:bytes, byte_size(buffer)},
        session: Session.summary(st.session),
        framing: :redacted
    }
  end

  defp redact_state(st), do: st

  defp redact_message({tag, socket, data}) when is_binary(data),
    do: {tag, socket, {:bytes, byte_size(data)}}

  defp redact_message(message), do: message

  @impl true
  def handle_info({tag, _socket, data}, %{tags: {tag, _, _, _}} = st) do
    st = refresh_autologout(%{st | buffer: st.buffer <> data})

    case process(st) do
      {:ok, %{draining: true, buffer: ""} = st} ->
        bye(st, "* BYE Server shutting down\r\n")

      {:ok, st} ->
        {:noreply, st}

      {:stop, st} ->
        st.transport.close(st.socket)
        {:stop, :normal, st}
    end
  end

  # The socket may have been closed by a failed send meanwhile.
  def handle_info({tag, _socket}, %{tags: {_, _, _, tag}} = st) do
    case st.transport.setopts(st.socket, active: @active_n) do
      :ok -> {:noreply, st}
      {:error, _} -> {:stop, :normal, st}
    end
  end

  def handle_info({tag, _socket}, %{tags: {_, tag, _, _}} = st), do: {:stop, :normal, st}
  def handle_info({tag, _socket, _reason}, %{tags: {_, _, tag, _}} = st), do: {:stop, :normal, st}

  def handle_info({:mailstore, _, _} = push, st) do
    {out, session} = Session.handle_push(push, st.session)
    send_out(st, out)
    st = track_actor(%{st | session: session})

    if Session.logout?(session) do
      st.transport.close(st.socket)
      {:stop, :normal, st}
    else
      {:noreply, st}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{actor_ref: ref} = st) do
    {out, session} = Session.handle_actor_down(st.session)
    send_out(st, out)
    st = track_actor(%{st | session: session, actor: nil, actor_ref: nil})

    if Session.logout?(session), do: {:stop, :normal, st}, else: {:noreply, st}
  end

  def handle_info(:autologout, st), do: bye(st, "* BYE Autologout\r\n")

  # BYE may be sent at any time (RFC 3501 7.1.5), during IDLE too.
  def handle_info(:drain, %{buffer: ""} = st), do: bye(st, "* BYE Server shutting down\r\n")
  def handle_info(:drain, st), do: {:noreply, %{st | draining: true}}

  def handle_info(_other, st), do: {:noreply, st}

  @impl true
  def terminate(_reason, st) do
    duration = System.monotonic_time() - st.opened_at
    :telemetry.execute([:mailstore, :imap, :connection, :close], %{duration: duration}, %{})
  end

  # Behind HAProxy the first bytes are a PROXY protocol header with the real client.
  # A LOCAL header (load balancer health check) has no client address.
  defp proxy_client(ref, transport) do
    case :ranch.recv_proxy_header(ref, 5_000) do
      {:ok, %{command: :proxy, src_address: ip}} ->
        ip

      {:ok, %{command: :local}} ->
        nil

      {:error, _} = error ->
        {:ok, socket} = :ranch.handshake(ref)
        transport.close(socket)
        exit({:shutdown, {:bad_proxy_header, error}})

      {:error, _, _} = error ->
        {:ok, socket} = :ranch.handshake(ref)
        transport.close(socket)
        exit({:shutdown, {:bad_proxy_header, error}})
    end
  end

  defp peer(transport, socket) do
    case transport.peername(socket) do
      {:ok, {ip, _port}} -> ip
      _ -> nil
    end
  end

  # Run every complete command in the buffer.
  defp process(st) do
    case Framing.next(st.buffer, st.framing) do
      {:command, command, rest, framing} ->
        {out, session} = Session.handle_command(command, st.session)
        send_out(st, out)
        framing = Framing.put_state(framing, auth_state(session))
        st = track_actor(%{st | buffer: rest, framing: framing, session: session})
        st = refresh_autologout(st)
        if Session.logout?(session), do: {:stop, st}, else: process(st)

      # The client waits for "+" and sends nothing more of this command.
      {:too_big, line, rest, framing} ->
        send_out(st, [tag_of(line), " NO [TOOBIG] Literal too large\r\n"])
        process(%{st | buffer: rest, framing: framing})

      {:continue, framing} ->
        send_out(st, "+ Ready for literal data\r\n")
        {:ok, %{st | framing: framing}}

      {:more, framing} ->
        {:ok, %{st | framing: framing}}

      {:error, reason} ->
        send_out(st, ["* BAD ", reason, "\r\n"])
        {:stop, st}
    end
  end

  defp bye(st, line) do
    send_out(st, line)
    st.transport.close(st.socket)
    {:stop, :normal, st}
  end

  # After LOGIN every client byte restarts the autologout; before it, the login
  # deadline set at connect stands.
  defp refresh_autologout(st) do
    if Session.authenticated?(st.session) do
      if st.autologout, do: :ok = Process.cancel_timer(st.autologout, info: false)
      %{st | autologout: Process.send_after(self(), :autologout, @autologout)}
    else
      st
    end
  end

  defp auth_state(session),
    do: if(Session.authenticated?(session), do: :authenticated, else: :not_authenticated)

  defp tag_of(line) do
    case :binary.split(line, [" ", "\r", "\n"]) do
      [tag, _] when tag != "" -> tag
      _ -> "*"
    end
  end

  # Monitor the account actor of the selected folder, so its death triggers a resync.
  defp track_actor(st) when st.actor == st.session.actor, do: st

  defp track_actor(st) do
    if st.actor_ref, do: Process.demonitor(st.actor_ref, [:flush])
    actor = Session.actor(st.session)
    %{st | actor: actor, actor_ref: actor && Process.monitor(actor)}
  end

  defp send_out(_st, []), do: :ok
  defp send_out(_st, ""), do: :ok
  defp send_out(st, out), do: st.transport.send(st.socket, out)
end
