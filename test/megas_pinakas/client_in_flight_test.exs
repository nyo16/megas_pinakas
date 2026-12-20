defmodule MegasPinakas.ClientInFlightTest do
  @moduledoc """
  `Client.execute/2` runs each operation inside
  `GrpcConnectionPool.with_channel/2`, so the pool counts it as in flight until
  the operation returns. Everything here depends on that count: the `in_flight`
  figure in `Client.status/1`, load-aware routing, graceful draining,
  `max_streams` admission and the circuit breaker.

  Each test starts its own pool against the emulator, because draining a pool
  or opening its breaker would break every later test sharing it.
  """

  use ExUnit.Case, async: false

  alias MegasPinakas.Client
  alias MegasPinakas.Config

  @moduletag :emulator

  defp start_pool(pool_opts \\ []) do
    name = :"#{__MODULE__}.Pool#{System.unique_integer([:positive])}"
    {host, port} = Config.emulator_endpoint()

    {:ok, config} =
      GrpcConnectionPool.Config.new(
        endpoint: [type: :local, host: host, port: port],
        pool: Keyword.merge([name: name, size: 1], pool_opts)
      )

    start_supervised!(Supervisor.child_spec({GrpcConnectionPool, config}, id: name))
    await_all_channels!(name, 400)
    name
  end

  # `GrpcConnectionPool.await_ready/2` returns once one channel is connected. A
  # pool that is still connecting its second channel routes everything to the
  # first, so wait until the pool reports every channel up.
  defp await_all_channels!(pool, 0) do
    flunk("#{inspect(pool)} never became healthy: #{inspect(GrpcConnectionPool.status(pool))}")
  end

  defp await_all_channels!(pool, attempts) do
    case GrpcConnectionPool.status(pool) do
      %{status: :healthy} ->
        :ok

      _connecting ->
        Process.sleep(25)
        await_all_channels!(pool, attempts - 1)
    end
  end

  # Starts a request whose operation blocks until `release/1`. Returns once the
  # operation is running, with the channel the pool gave it.
  defp start_blocked_request(pool) do
    test_pid = self()

    task =
      Task.async(fn ->
        Client.execute(
          fn channel ->
            send(test_pid, {:operation_running, self(), channel})

            receive do
              :release -> {:ok, :released}
            end
          end,
          pool: pool
        )
      end)

    assert_receive {:operation_running, operation_pid, channel}, 5_000
    %{task: task, operation_pid: operation_pid, channel: channel}
  end

  defp release(%{task: task, operation_pid: operation_pid}) do
    send(operation_pid, :release)
    Task.await(task)
  end

  defp in_flight(pool), do: Client.status(pool: pool).in_flight

  describe "in-flight tracking" do
    test "a request is in flight for as long as its operation runs" do
      pool = start_pool()
      assert in_flight(pool) == 0

      request = start_blocked_request(pool)
      assert in_flight(pool) == 1

      assert release(request) == {:ok, :released}
      assert in_flight(pool) == 0
    end

    test "a failing operation does not stay in flight" do
      pool = start_pool()

      assert {:error, {:execution_error, "boom"}} =
               Client.execute(fn _channel -> raise "boom" end, pool: pool)

      assert {:error, {:execution_error, {:exit, :gone}}} =
               Client.execute(fn _channel -> exit(:gone) end, pool: pool)

      assert {:error, {:execution_error, {:throw, :ball}}} =
               Client.execute(fn _channel -> throw(:ball) end, pool: pool)

      assert {:error, {:auth_error, :no_token}} =
               Client.execute(
                 fn _channel -> raise MegasPinakas.AuthError, reason: :no_token end,
                 pool: pool
               )

      assert {:error, {:not_found, "gone"}} =
               Client.execute(
                 fn _channel -> {:error, %GRPC.RPCError{status: 5, message: "gone"}} end,
                 pool: pool
               )

      assert in_flight(pool) == 0
    end
  end

  # with_channel/2 reports its own failures as `{:error, atom}`, and turns an
  # ArgumentError raised by its callback into `{:error, :not_connected}`.
  describe "operation outcomes that resemble pool errors" do
    test "an operation returning {:error, atom} is not reported as a pool error" do
      pool = start_pool()

      for reason <- [:not_connected, :draining, :max_streams_reached] do
        assert Client.execute(fn _channel -> {:error, reason} end, pool: pool) ==
                 {:error, reason}
      end
    end

    test "an ArgumentError raised by the operation is an execution error" do
      pool = start_pool()

      assert Client.execute(fn _channel -> raise ArgumentError, "bad row key" end, pool: pool) ==
               {:error, {:execution_error, "bad row key"}}
    end
  end

  describe "load-aware routing" do
    test ":least_in_flight routes around a channel with a request in flight" do
      pool = start_pool(size: 2, strategy: :least_in_flight)
      busy = start_blocked_request(pool)

      channels =
        for _ <- 1..20 do
          {:ok, channel} = Client.execute(fn channel -> {:ok, channel} end, pool: pool)
          channel.adapter_payload
        end

      refute busy.channel.adapter_payload in channels
      assert release(busy) == {:ok, :released}
    end
  end

  describe "graceful draining" do
    test "waits for in-flight requests and rejects new ones" do
      pool = start_pool()
      request = start_blocked_request(pool)

      assert GrpcConnectionPool.drain(pool, timeout: 50) == {:error, {:timeout, 1}}

      assert Client.execute(fn _channel -> {:ok, :ran} end, pool: pool) ==
               {:error, {:pool_error, :draining}}

      assert release(request) == {:ok, :released}
      assert GrpcConnectionPool.drain(pool, timeout: 1_000) == :ok
    end
  end

  describe "max_streams" do
    test "rejects a request while the channel is at its cap" do
      pool = start_pool(max_streams: 1)
      request = start_blocked_request(pool)

      assert Client.execute(fn _channel -> {:ok, :ran} end, pool: pool) ==
               {:error, {:pool_error, :max_streams_reached}}

      assert release(request) == {:ok, :released}
      assert Client.execute(fn _channel -> {:ok, :ran} end, pool: pool) == {:ok, :ran}
    end
  end

  describe "circuit breaker" do
    test "counts a transport error returned by the operation" do
      pool = start_pool(circuit_breaker: [error_threshold: 1, cooldown_ms: 60_000])
      handler_id = {__MODULE__, System.unique_integer([:positive])}
      test_pid = self()

      :telemetry.attach(
        handler_id,
        [:grpc_connection_pool, :channel, :circuit_open],
        fn _event, _measurements, metadata, _config ->
          send(test_pid, {:circuit_open, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      assert Client.execute(
               fn _channel -> {:error, %GRPC.RPCError{status: 14, message: "down"}} end,
               pool: pool
             ) == {:error, {:unavailable, "down"}}

      assert_received {:circuit_open, %{pool_name: ^pool}}
    end
  end
end
