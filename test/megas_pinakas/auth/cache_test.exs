defmodule MegasPinakas.Auth.CacheTest do
  use ExUnit.Case, async: false

  alias MegasPinakas.Auth
  alias MegasPinakas.Auth.Cache

  # Counts how many times the underlying token source actually ran, which is the
  # property that matters: an uncached fetch cost 911.9 ms per RPC.
  @auth_env_keys [
    :token_source,
    :goth,
    :emulator,
    :allow_gcloud_auth_fallback,
    GrpcConnectionPool
  ]

  defp with_clean_auth_env(fun) do
    saved = for key <- @auth_env_keys, do: {key, Application.fetch_env(:megas_pinakas, key)}
    env_host = System.get_env("BIGTABLE_EMULATOR_HOST")

    try do
      fun.()
    after
      for {key, original} <- saved do
        case original do
          {:ok, value} -> Application.put_env(:megas_pinakas, key, value)
          :error -> Application.delete_env(:megas_pinakas, key)
        end
      end

      if env_host do
        System.put_env("BIGTABLE_EMULATOR_HOST", env_host)
      else
        System.delete_env("BIGTABLE_EMULATOR_HOST")
      end

      Cache.invalidate()
    end
  end

  # Counts how many times the underlying token source actually ran, which is the
  # property that matters: an uncached fetch cost 911.9 ms per RPC.
  defp with_counting_source(fun, opts \\ []) do
    ttl = Keyword.get(opts, :ttl, 3_600)
    gate = Keyword.get(opts, :gate)
    result = Keyword.get(opts, :result, :ok)
    counter = :counters.new(1, [:write_concurrency])

    with_clean_auth_env(fn ->
      Application.put_env(:megas_pinakas, :token_source, fn ->
        :counters.add(counter, 1, 1)
        maybe_wait_gate(gate)
        source_result(result, counter, ttl)
      end)

      Cache.invalidate()
      fun.(counter)
    end)
  end

  defp maybe_wait_gate(nil), do: :ok

  defp maybe_wait_gate(gate) do
    send(gate, {:source_entered, self()})

    receive do
      :release_source -> :ok
    end
  end

  defp source_result(:ok, counter, ttl) do
    n = :counters.get(counter, 1)
    {:ok, %{token: "Bearer token-#{n}", expires_at: System.os_time(:second) + ttl}}
  end

  defp source_result({:error, reason}, _counter, _ttl), do: {:error, reason}

  # Spawns `n` concurrent `Cache.fetch_token/0` callers and blocks until every
  # caller's `:refresh` call has been sent to the Cache GenServer via BEAM send
  # tracing (deterministic, zero sleeps).
  defp spawn_queued_callers(n) do
    cache_pid = Process.whereis(Cache)
    test_pid = self()

    tasks =
      for _ <- 1..n do
        Task.async(fn ->
          :erlang.trace(self(), true, [:send, {:tracer, test_pid}])

          try do
            Cache.fetch_token()
          after
            :erlang.trace(self(), false, [:send])
          end
        end)
      end

    for _ <- 1..n do
      assert_receive {:trace, _caller, :send, {:"$gen_call", _, :refresh}, ^cache_pid}, 2_000
    end

    tasks
  end

  defp fetch_count(counter), do: :counters.get(counter, 1)

  describe "caching" do
    test "a second fetch issues no new token fetch" do
      with_counting_source(fn counter ->
        assert {:ok, token} = Cache.fetch_token()
        assert fetch_count(counter) == 1

        assert {:ok, ^token} = Cache.fetch_token()
        assert fetch_count(counter) == 1
      end)
    end

    test "many sequential fetches still cost one token fetch" do
      with_counting_source(fn counter ->
        tokens = for _ <- 1..50, do: Cache.fetch_token()

        assert Enum.uniq(tokens) |> length() == 1
        assert fetch_count(counter) == 1
      end)
    end

    test "request_opts/1 reuses the cached token and supports per-call :timeout" do
      with_counting_source(fn counter ->
        Application.delete_env(:megas_pinakas, :emulator)
        Application.delete_env(:megas_pinakas, GrpcConnectionPool)
        System.delete_env("BIGTABLE_EMULATOR_HOST")

        opts = Auth.request_opts()
        assert %{"authorization" => "Bearer token-1"} = Keyword.fetch!(opts, :metadata)
        assert fetch_count(counter) == 1

        custom = Auth.request_opts(timeout: 2_500)
        assert Keyword.fetch!(custom, :timeout) == 2_500

        for _ <- 1..10, do: Auth.request_opts()
        assert fetch_count(counter) == 1

        for bad <- [0, -100, "5000"] do
          assert_raise ArgumentError, ~r/:timeout must be a positive integer/, fn ->
            Auth.request_opts(timeout: bad)
          end
        end
      end)
    end

    test "invalidate/1 forces a refetch" do
      with_counting_source(fn counter ->
        assert {:ok, "Bearer token-1"} = Cache.fetch_token()
        assert :ok = Cache.invalidate()
        assert {:ok, "Bearer token-2"} = Cache.fetch_token()
        assert fetch_count(counter) == 2
      end)
    end
  end

  describe "expiry" do
    test "a token near expiry is refreshed" do
      # 30s of life left is inside the 60s refresh margin.
      with_counting_source(
        fn counter ->
          assert {:ok, "Bearer token-1"} = Cache.fetch_token()
          assert {:ok, "Bearer token-2"} = Cache.fetch_token()
          assert fetch_count(counter) == 2
        end,
        ttl: 30
      )
    end

    test "a token comfortably in date is not refreshed" do
      with_counting_source(
        fn counter ->
          assert {:ok, "Bearer token-1"} = Cache.fetch_token()
          assert {:ok, "Bearer token-1"} = Cache.fetch_token()
          assert fetch_count(counter) == 1
        end,
        ttl: 120
      )
    end

    test "peek/0 exposes the stored expiry" do
      now = System.os_time(:second)

      with_counting_source(
        fn _counter ->
          assert {:ok, _token} = Cache.fetch_token()
          assert {:ok, "Bearer token-1", expires_at} = Cache.peek()
          assert_in_delta expires_at, now + 3_600, 5
        end,
        ttl: 3_600
      )
    end
  end

  describe "single-flight refresh" do
    test "N concurrent callers at expiry trigger one token fetch" do
      callers = 25
      test_pid = self()

      with_counting_source(
        fn counter ->
          first = Task.async(fn -> Cache.fetch_token() end)
          assert_receive {:source_entered, source_pid}, 1_000

          others = spawn_queued_callers(callers - 1)
          send(source_pid, :release_source)

          results = Enum.map([first | others], &Task.await(&1, 5_000))

          assert Enum.all?(results, &match?({:ok, "Bearer token-1"}, &1)),
                 "expected every caller to receive the same token, got #{inspect(Enum.uniq(results))}"

          assert fetch_count(counter) == 1, """
          Expected 1 token fetch for #{callers} concurrent callers, got #{fetch_count(counter)}.

          Without a single-flight refresh, token expiry under load produces a
          thundering herd of ~900 ms gcloud subprocess spawns.
          """
        end,
        gate: test_pid
      )
    end
  end

  describe "failures" do
    test "a failing source returns the error and caches no token" do
      with_counting_source(
        fn counter ->
          assert {:error, :boom} = Cache.fetch_token()
          assert Cache.peek() == :error
          assert fetch_count(counter) == 1
        end,
        result: {:error, :boom}
      )
    end

    test "a failure is remembered: N calls within the window cost one source call" do
      with_counting_source(
        fn counter ->
          results = for _ <- 1..50, do: Cache.fetch_token()

          assert Enum.uniq(results) == [{:error, :boom}]

          assert fetch_count(counter) == 1, """
          Expected the failing token source to run once for 50 calls, got #{fetch_count(counter)}.

          Without a negative cache, a broken credential re-runs the ~1 s token
          fetch (and logs) on every RPC.
          """
        end,
        result: {:error, :boom}
      )
    end

    test "concurrent callers behind a failing refresh share one source call" do
      callers = 25
      test_pid = self()

      with_counting_source(
        fn counter ->
          first = Task.async(fn -> Cache.fetch_token() end)
          assert_receive {:source_entered, source_pid}, 1_000

          others = spawn_queued_callers(callers - 1)
          send(source_pid, :release_source)

          results = Enum.map([first | others], &Task.await(&1, 5_000))

          assert Enum.uniq(results) == [{:error, :boom}]
          assert fetch_count(counter) == 1
        end,
        result: {:error, :boom},
        gate: test_pid
      )
    end

    test "invalidate/1 forgets the failure so the source is retried" do
      with_counting_source(
        fn counter ->
          assert {:error, :boom} = Cache.fetch_token()
          assert :ok = Cache.invalidate()
          assert {:error, :boom} = Cache.fetch_token()
          assert fetch_count(counter) == 2
        end,
        result: {:error, :boom}
      )
    end

    test "a raising source is contained and its failure is cached" do
      cache_pid = Process.whereis(Cache)
      original = Application.get_env(:megas_pinakas, :token_source)
      counter = :counters.new(1, [])

      Application.put_env(:megas_pinakas, :token_source, fn ->
        :counters.add(counter, 1, 1)
        raise ArgumentError, "bad credentials"
      end)

      Cache.invalidate()

      try do
        for _ <- 1..10 do
          assert {:error, {:token_source_error, "bad credentials"}} = Cache.fetch_token()
        end

        assert :counters.get(counter, 1) == 1
        assert Process.whereis(Cache) == cache_pid
      after
        if original,
          do: Application.put_env(:megas_pinakas, :token_source, original),
          else: Application.delete_env(:megas_pinakas, :token_source)

        Cache.invalidate()
      end
    end

    test "a stale token plus a remembered failure does not re-run the source" do
      # A token inside the refresh margin is still in the table when its
      # refresh fails. The stale token must not keep triggering refreshes that
      # the negative cache was meant to suppress.
      with_counting_source(
        fn counter ->
          # Fetch 1 caches a token with 30 s left — already inside the 60 s
          # margin — so fetch 2 refreshes.
          assert {:ok, "Bearer token-1"} = Cache.fetch_token()
          assert fetch_count(counter) == 1

          Application.put_env(:megas_pinakas, :token_source, fn ->
            :counters.add(counter, 1, 1)
            {:error, :revoked}
          end)

          assert {:error, :revoked} = Cache.fetch_token()
          assert fetch_count(counter) == 2

          for _ <- 1..20, do: assert({:error, :revoked} = Cache.fetch_token())
          assert fetch_count(counter) == 2
        end,
        ttl: 30
      )
    end

    test "redacts invalid token source results so raw Bearer tokens never leak" do
      secret = "Bearer ya29.super-secret-value"

      with_clean_auth_env(fn ->
        Application.put_env(:megas_pinakas, :token_source, fn ->
          {:ok, %{token: secret, expires_at: "not_an_integer"}}
        end)

        Cache.invalidate()

        assert {:error, {:invalid_token_source_result, {:ok, {:map, [:expires_at, :token]}}}} =
                 result = Cache.fetch_token()

        refute inspect(result) =~ secret
      end)
    end

    test "timeout on Cache GenServer returns :token_refresh_timeout without bypassing cache" do
      with_counting_source(fn counter ->
        timeout_server =
          spawn(fn ->
            receive do
              {:"$gen_call", _from, :refresh} -> exit(:timeout)
            end
          end)

        assert Cache.fetch_token(timeout_server) == {:error, :token_refresh_timeout}
        assert fetch_count(counter) == 0
      end)
    end

    test "noproc on Cache GenServer degrades to uncached fetch" do
      with_counting_source(fn counter ->
        assert {:ok, "Bearer token-1"} = Cache.fetch_token(:nonexistent_auth_cache_server)
        assert fetch_count(counter) == 1
      end)
    end
  end

  describe "gcloud fallback gating" do
    test "is allowed outside production builds" do
      with_clean_auth_env(fn ->
        Application.delete_env(:megas_pinakas, :allow_gcloud_auth_fallback)
        assert Auth.gcloud_fallback_allowed?()
      end)
    end

    test "explicit config overrides the compile-time default" do
      with_clean_auth_env(fn ->
        Application.put_env(:megas_pinakas, :allow_gcloud_auth_fallback, false)
        refute Auth.gcloud_fallback_allowed?()
      end)
    end

    test "raises ArgumentError on non-boolean :allow_gcloud_auth_fallback" do
      with_clean_auth_env(fn ->
        for bad <- ["true", 1, :yes, nil] do
          Application.put_env(:megas_pinakas, :allow_gcloud_auth_fallback, bad)

          assert_raise ArgumentError, ~r/:allow_gcloud_auth_fallback must be a boolean/, fn ->
            Auth.gcloud_fallback_allowed?()
          end
        end
      end)
    end

    test "fetch_fresh_token/0 reports the gate rather than shelling out" do
      with_clean_auth_env(fn ->
        Application.delete_env(:megas_pinakas, :token_source)
        Application.delete_env(:megas_pinakas, :goth)
        Application.put_env(:megas_pinakas, :allow_gcloud_auth_fallback, false)

        assert {:error, :gcloud_fallback_disabled} = Auth.fetch_fresh_token()
      end)
    end
  end

  describe "Goth token source" do
    defmodule FakeGoth do
      def fetch(:err), do: {:error, :invalid_grant}
    end

    test "returns :goth_not_available when the Goth module is not loaded" do
      assert Auth.fetch_goth_token_from(MegasPinakas.NonExistentGothModule, MyApp.Goth) ==
               {:error, :goth_not_available}
    end

    test "fails closed on Goth {:error, reason} without falling back to gcloud" do
      with_clean_auth_env(fn ->
        Application.put_env(:megas_pinakas, :allow_gcloud_auth_fallback, true)

        assert Auth.fetch_goth_token_from(FakeGoth, :err) ==
                 {:error, {:goth_error, :invalid_grant}}
      end)
    end

    test "succeeds with a real Goth server and catches :goth_exit on missing server" do
      with_clean_auth_env(fn ->
        Application.delete_env(:megas_pinakas, :token_source)
        Application.put_env(:megas_pinakas, :allow_gcloud_auth_fallback, true)

        ok_name = :"goth_ok_#{System.unique_integer([:positive])}"

        ok_http = fn _req ->
          {:ok,
           %{
             status: 200,
             headers: [],
             body:
               Jason.encode!(%{
                 access_token: "goth-tok-123",
                 expires_in: 3600,
                 token_type: "Bearer"
               })
           }}
        end

        start_supervised!(
          Supervisor.child_spec(
            {Goth, name: ok_name, source: {:metadata, []}, http_client: ok_http, prefetch: :sync},
            id: ok_name
          )
        )

        Application.put_env(:megas_pinakas, :goth, ok_name)

        assert {:ok, %{token: "Bearer goth-tok-123", expires_at: exp}} =
                 Auth.fetch_fresh_token()

        assert is_integer(exp) and exp > Cache.now()

        Application.put_env(:megas_pinakas, :goth, :missing_goth_process)
        assert {:error, {:goth_exit, _reason}} = Auth.fetch_fresh_token()
      end)
    end
  end

  describe "run_gcloud_port/3 subprocess handling" do
    test "parses last non-empty stdout line and ignores stderr" do
      sh = System.find_executable("sh")
      script = "echo 'warning on stderr' >&2; printf 'noise\\n\\n  ya29.real_token  \\n\\n'"

      assert {:ok, %{token: "Bearer ya29.real_token", expires_at: exp}} =
               Auth.run_gcloud_port(sh, ["-c", script], 5_000)

      assert is_integer(exp) and exp > Cache.now()
    end

    test "returns exit status and empty output errors" do
      sh = System.find_executable("sh")

      assert {:error, {:gcloud_error, {:exit_status, 7}}} =
               Auth.run_gcloud_port(sh, ["-c", "exit 7"], 5_000)

      assert {:error, {:gcloud_error, :empty_output}} =
               Auth.run_gcloud_port(sh, ["-c", "printf '   \\n'"], 5_000)
    end

    test "times out and kills the OS child process" do
      sh = System.find_executable("sh")

      pid_file =
        Path.join(System.tmp_dir!(), "mp_gcloud_test_#{System.unique_integer([:positive])}")

      tmp_file = pid_file <> ".tmp"
      cmd = "echo $$ > #{tmp_file} && mv #{tmp_file} #{pid_file}; exec sleep 30"

      try do
        assert {:error, :gcloud_timeout} = Auth.run_gcloud_port(sh, ["-c", cmd], 200)
        assert File.exists?(pid_file)
        child_pid = pid_file |> File.read!() |> String.trim()
        assert child_pid =~ ~r/^\d+$/
        assert wait_for_pid_exit(child_pid, System.monotonic_time(:millisecond) + 1_000)
      after
        if File.exists?(pid_file) do
          pid = pid_file |> File.read!() |> String.trim()
          if pid =~ ~r/^\d+$/, do: System.cmd("kill", ["-KILL", pid], stderr_to_stdout: true)
        end

        File.rm(tmp_file)
        File.rm(pid_file)
      end
    end

    test "enforces hard deadline even under continuous stdout" do
      sh = System.find_executable("sh")

      assert {:error, :gcloud_timeout} =
               Auth.run_gcloud_port(sh, ["-c", "while true; do printf 'noise\\n'; done"], 100)
    end
  end

  defp wait_for_pid_exit(child_pid, deadline) do
    case System.cmd("kill", ["-0", child_pid], stderr_to_stdout: true) do
      {_out, code} when code != 0 ->
        true

      {_out, 0} ->
        if System.monotonic_time(:millisecond) < deadline do
          :erlang.yield()
          wait_for_pid_exit(child_pid, deadline)
        else
          false
        end
    end
  end

  # The single clock behind token expiry. Auth stamps `expires_at` with it and
  # Cache compares against it, so the two must not drift apart.
  describe "now/0" do
    test "returns the current unix time in seconds" do
      before = System.os_time(:second)
      now = Cache.now()
      later = System.os_time(:second)

      assert is_integer(now)
      assert now >= before
      assert now <= later
    end
  end
end
