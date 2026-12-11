defmodule MegasPinakas.Streaming do
  @moduledoc """
  Streaming module for BigTable reads using Elixir Streams.

  Provides Stream-compatible iterators for reading large datasets efficiently
  without loading all data into memory at once.

  Compatible with `Stream.resource/3` and standard Stream operations.

  ## Examples

      # Stream all rows in a range
      MegasPinakas.Streaming.stream_rows(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      )
      |> Stream.take(100)
      |> Enum.to_list()

      # Stream with transformation
      MegasPinakas.Streaming.stream_rows(project, instance, "metrics",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("cpu:")])
      )
      |> Stream.map(&MegasPinakas.row_to_map/1)
      |> Stream.filter(fn data ->
        match?({:ok, v} when v > 0.9, MegasPinakas.Types.decode(:float, data["cf"]["value"] || <<>>))
      end)
      |> Enum.take(10)

      # Process in chunks
      MegasPinakas.Streaming.stream_rows(project, instance, "logs",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("log:")])
      )
      |> Stream.chunk_every(100)
      |> Stream.each(fn chunk -> process_batch(chunk) end)
      |> Stream.run()

  ## Failure

  A mid-stream failure raises `MegasPinakas.StreamError`. A lazy stream has no
  return value to carry an error tuple, and halting quietly would make
  `Enum.to_list/1` return partial data indistinguishable from a complete result.
  Transient gRPC statuses (`:unavailable`, `:deadline_exceeded`, `:aborted`) are
  retried per batch before raising; see the `:max_retries` option of
  `stream_rows/4`.
  """

  require Logger

  alias Google.Bigtable.V2.RowRange
  alias Google.Bigtable.V2.RowSet
  alias MegasPinakas
  alias MegasPinakas.Filter
  alias MegasPinakas.StreamError

  # ============================================================================
  # Row Streaming
  # ============================================================================

  # Each batch is one ReadRows RPC that is fetched and drained in full.
  #
  # This is deliberate. A single long-lived server stream consumed lazily would
  # cost one RPC instead of ceil(N/batch_size), but abandoning such a stream
  # mid-iteration leaks a gRPC stream process and its buffered rows permanently —
  # measured at 250 processes and 1.28 GB for 250 abandoned streams. Reclaiming
  # them needs `GRPC.Stub.cancel/1`, which requires the `%GRPC.Client.Stream{}`
  # struct that `Stub.read_rows/3` does not return; killing the owning process
  # does not reap it either. Draining every batch is structurally leak-free and
  # needs no gRPC internals.
  #
  # The cost is round trips, so the default batch is large. A batch that comes
  # back short of the limit requested proves the row set is exhausted, so no
  # trailing empty probe is issued: scanning N rows costs exactly
  # ceil(N / batch_size) RPCs when N is not a multiple of batch_size, and one
  # more when it is. Scanning 20 000 rows (a multiple of every size below, so
  # each count includes the probe):
  #
  #     single RPC (eager read_rows)    56.4 ms    1 RPC
  #     batch_size 10_000               61.1 ms    3 RPCs   <- default
  #     batch_size  1_000              171.8 ms   21 RPCs   <- previous default
  #     batch_size    100              896.5 ms  201 RPCs
  #
  # 10_000 lands within 8% of the single-RPC ideal.
  @default_batch_size 10_000

  @default_max_retries 3
  @retryable_statuses [:unavailable, :deadline_exceeded, :aborted]
  @backoff_base_ms 100
  @backoff_cap_ms 2_000

  @doc """
  Creates a Stream that yields rows from BigTable.

  Rows are fetched in batches as the stream is consumed, so memory is bounded by
  `:batch_size` rather than by the size of the result set.

  ## Options

    * `:rows` - `%Google.Bigtable.V2.RowSet{}` specifying which rows to read
      (see `MegasPinakas.row_set/1` and `MegasPinakas.row_set_from_ranges/1`);
      `nil` reads the whole table
    * `:filter` - RowFilter to apply
    * `:batch_size` - Rows to fetch per round trip, a positive integer
      (default: #{@default_batch_size})
    * `:rows_limit` - Maximum number of rows the stream will ever yield, a
      non-negative integer. `0` and `nil` both mean unlimited, matching the
      ReadRows proto
    * `:max_retries` - How many times a batch whose RPC fails with a transient
      status (`:unavailable`, `:deadline_exceeded`, `:aborted`) is re-issued
      before the stream raises (default: #{@default_max_retries}). Retries back
      off exponentially from #{@backoff_base_ms} ms, capped at #{@backoff_cap_ms} ms
    * `:app_profile_id` - App profile to use

  Invalid `:rows`, `:batch_size`, `:rows_limit` or `:max_retries` raise
  `ArgumentError` when the stream is built, before any request is issued.

  ## Choosing a batch size

  `:batch_size` trades round trips against peak memory: each batch is fetched in
  full before its rows are yielded, so the buffer holds up to `:batch_size` rows
  (roughly 3.4 KB per row in the benchmark fixture). Lower it when rows are large
  or when you expect to stop early; raise it for long scans.

  ## Telemetry

  Emits `[:megas_pinakas, :stream, :start]` on first demand, then exactly one of:

    * `[:megas_pinakas, :stream, :stop]` — the stream ran to exhaustion
    * `[:megas_pinakas, :stream, :cancelled]` — the consumer stopped early, or
      the stream failed (see below)

  Every event's metadata carries `:project`, `:instance`, `:table`, `:batch_size`
  and a `:stream_ref` — a reference unique to this stream, so the events of one
  stream can be joined.

  Two further events describe failures:

    * `[:megas_pinakas, :stream, :retry]` — a batch failed with a transient
      status and is about to be re-issued. Measurements: `%{attempt: n}` (1 for
      the first retry). Metadata adds `:reason`
    * `[:megas_pinakas, :stream, :exception]` — a batch failed permanently and
      the stream is about to raise `MegasPinakas.StreamError`. Measurements match
      `:stop` (`duration`, `rows_emitted`, `batches`); metadata adds `:reason`.
      Because `Stream.resource/3` runs its cleanup with the state from before the
      failing call, the `:exception` event is always **followed by a
      `:cancelled` event** for the same `:stream_ref`. Treat `:cancelled` as
      "did not run to exhaustion" and join on `:stream_ref` to tell abandonment
      from failure

  These are distinct from the per-batch `[:megas_pinakas, :request, :*]` spans; a
  lazily-consumed stream has no single duration a request span could represent.

  ## Examples

      # Stream all users
      stream = MegasPinakas.Streaming.stream_rows(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      )

      # Take first 10
      stream |> Enum.take(10)

      # Count all
      stream |> Enum.count()

      # Filter and map
      stream
      |> Stream.map(&MegasPinakas.row_to_map/1)
      |> Stream.filter(fn data -> data["cf"]["status"] == "active" end)
      |> Enum.to_list()
  """
  @spec stream_rows(String.t(), String.t(), String.t(), keyword()) :: Enumerable.t()
  def stream_rows(project, instance, table, opts \\ []) do
    batch_size = Keyword.get(opts, :batch_size, @default_batch_size)
    max_retries = Keyword.get(opts, :max_retries, @default_max_retries)
    remaining = normalize_rows_limit(Keyword.get(opts, :rows_limit))
    # Undocumented seam for tests: lets the retry path be driven by a fake
    # fetcher without a network. Same signature as `MegasPinakas.read_rows/4`
    # (or returning `{:ok, rows, cursor}` / `{:error, reason, cursor}`).
    read_fun = Keyword.get(opts, :read_fun, &MegasPinakas.read_rows_with_cursor/4)

    validate_positive_integer!(:batch_size, batch_size)
    validate_non_negative_integer!(:max_retries, max_retries)
    validate_row_set!(Keyword.get(opts, :rows))

    unless is_function(read_fun, 4) do
      raise ArgumentError, ":read_fun must be a 4-arity function, got: #{inspect(read_fun)}"
    end

    read_opts =
      Keyword.drop(opts, [:batch_size, :rows_limit, :max_rows, :max_retries, :read_fun])

    config = %{
      project: project,
      instance: instance,
      table: table,
      opts: Keyword.delete(read_opts, :rows),
      row_set: Keyword.get(read_opts, :rows),
      batch_size: batch_size,
      remaining: remaining,
      max_retries: max_retries,
      read_fun: read_fun
    }

    Stream.resource(
      fn -> init_stream(config) end,
      fn state -> next_rows(state) end,
      fn state -> finish_stream(state) end
    )
  end

  @doc """
  Creates a Stream that yields rows as maps.

  Convenience wrapper that converts each row to a map using `MegasPinakas.row_to_map/1`.

  ## Examples

      MegasPinakas.Streaming.stream_rows_as_maps(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      )
      |> Stream.filter(fn %{"cf" => cf} -> cf["status"] == "active" end)
      |> Enum.take(100)
  """
  @spec stream_rows_as_maps(String.t(), String.t(), String.t(), keyword()) :: Enumerable.t()
  def stream_rows_as_maps(project, instance, table, opts \\ []) do
    stream_rows(project, instance, table, opts)
    |> Stream.map(&MegasPinakas.row_to_map/1)
  end

  @doc """
  Creates a Stream that yields {row_key, data_map} tuples.

  Useful when you need both the row key and the data.

  ## Examples

      MegasPinakas.Streaming.stream_rows_with_keys(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      )
      |> Enum.into(%{})  # Creates a map of row_key => data
  """
  @spec stream_rows_with_keys(String.t(), String.t(), String.t(), keyword()) :: Enumerable.t()
  def stream_rows_with_keys(project, instance, table, opts \\ []) do
    stream_rows(project, instance, table, opts)
    |> Stream.map(fn row ->
      {MegasPinakas.row_key(row), MegasPinakas.row_to_map(row)}
    end)
  end

  # ============================================================================
  # Row Range Streaming
  # ============================================================================

  @doc """
  Creates a Stream over a row key range.

  ## Examples

      # Stream rows from "a" to "z"
      MegasPinakas.Streaming.stream_range(project, instance, "table", "a", "z")
      |> Enum.to_list()

      # Stream with a prefix
      MegasPinakas.Streaming.stream_prefix(project, instance, "table", "user#")
      |> Enum.take(100)
  """
  @spec stream_range(String.t(), String.t(), String.t(), binary(), binary(), keyword()) ::
          Enumerable.t()
  def stream_range(project, instance, table, start_key, end_key, opts \\ []) do
    row_range = MegasPinakas.row_range(start_key, end_key)
    row_set = MegasPinakas.row_set_from_ranges([row_range])

    opts = Keyword.put(opts, :rows, row_set)
    stream_rows(project, instance, table, opts)
  end

  @doc """
  Creates a Stream over rows matching a key prefix.

  ## Examples

      MegasPinakas.Streaming.stream_prefix(project, instance, "users", "user#active:")
      |> Stream.map(&MegasPinakas.row_to_map/1)
      |> Enum.to_list()
  """
  @spec stream_prefix(String.t(), String.t(), String.t(), binary(), keyword()) :: Enumerable.t()
  def stream_prefix(project, instance, table, prefix, opts \\ []) do
    row_range = MegasPinakas.row_range_prefix(prefix)
    row_set = MegasPinakas.row_set_from_ranges([row_range])

    opts = Keyword.put(opts, :rows, row_set)
    stream_rows(project, instance, table, opts)
  end

  # ============================================================================
  # Chunked Operations
  # ============================================================================

  @doc """
  Streams rows and processes them in chunks, returning chunk results.

  Useful for batch processing with results accumulation.

  ## Examples

      MegasPinakas.Streaming.stream_in_chunks(project, instance, "users",
        [rows: row_set],
        chunk_size: 100,
        process_fn: fn chunk ->
          # Process batch and return count
          length(chunk)
        end
      )
      |> Enum.sum()  # Total rows processed
  """
  @spec stream_in_chunks(String.t(), String.t(), String.t(), keyword(), keyword()) ::
          Enumerable.t()
  def stream_in_chunks(project, instance, table, read_opts, opts) do
    chunk_size = Keyword.get(opts, :chunk_size, 100)
    process_fn = Keyword.get(opts, :process_fn, fn chunk -> chunk end)

    stream_rows(project, instance, table, read_opts)
    |> Stream.chunk_every(chunk_size)
    |> Stream.map(process_fn)
  end

  # ============================================================================
  # Stream Utilities
  # ============================================================================

  @doc """
  Counts the rows matching the criteria.

  Every matching row still has to be read — BigTable has no server-side count —
  but memory stays bounded by `:batch_size`. Each row is reduced on the server
  to at most one cell with its value stripped (`cells_per_row_limit_filter(1)`
  followed by `strip_value_filter()`), chained after any caller-supplied
  `:filter`, so only row keys cross the wire.

  ## Examples

      count = MegasPinakas.Streaming.count_rows(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      )
  """
  @spec count_rows(String.t(), String.t(), String.t(), keyword()) :: non_neg_integer()
  def count_rows(project, instance, table, opts \\ []) do
    stream_rows(project, instance, table, key_only_opts(opts))
    |> Enum.reduce(0, fn _row, acc -> acc + 1 end)
  end

  @doc """
  Checks if any rows exist matching the criteria.

  Issues a single request for at most one row, stripping cell values on the server.

  ## Examples

      exists? = MegasPinakas.Streaming.rows_exist?(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("admin#")])
      )
  """
  @spec rows_exist?(String.t(), String.t(), String.t(), keyword()) :: boolean()
  def rows_exist?(project, instance, table, opts \\ []) do
    first_row(project, instance, table, key_only_opts(opts)) != :none
  end

  defp key_only_opts(opts) do
    tail = [
      Filter.cells_per_row_limit_filter(1),
      Filter.strip_value_filter()
    ]

    filter =
      case Keyword.get(opts, :filter) do
        nil -> Filter.chain_filters(tail)
        caller_filter -> Filter.chain_filters([caller_filter | tail])
      end

    Keyword.put(opts, :filter, filter)
  end

  @doc """
  Gets the first row matching the criteria, if any.

  Issues a single request for at most one row.

  ## Examples

      case MegasPinakas.Streaming.first_row(project, instance, "users",
        rows: MegasPinakas.row_set_from_ranges([MegasPinakas.row_range_prefix("user#")])
      ) do
        {:ok, row} -> process_row(row)
        :none -> handle_empty()
      end
  """
  @spec first_row(String.t(), String.t(), String.t(), keyword()) :: {:ok, term()} | :none
  def first_row(project, instance, table, opts \\ []) do
    opts = Keyword.merge(opts, rows_limit: 1, batch_size: 1)

    # `rows_limit: 1` bounds the stream to one row, so draining it (rather than
    # `Enum.take(1)`) lets the resource halt itself and emit `:stop`, not
    # `:cancelled`.
    case stream_rows(project, instance, table, opts) |> Enum.to_list() do
      [row] -> {:ok, row}
      [] -> :none
    end
  end

  # ============================================================================
  # Private Helpers - Option validation
  # ============================================================================

  # A `:rows_limit` of 0 means "no limit" in the ReadRows proto; normalize it so
  # it cannot be confused with "yield nothing".
  defp normalize_rows_limit(nil), do: :infinity
  defp normalize_rows_limit(0), do: :infinity
  defp normalize_rows_limit(limit) when is_integer(limit) and limit > 0, do: limit

  defp normalize_rows_limit(other) do
    raise ArgumentError,
          ":rows_limit must be a non-negative integer or nil, got: #{inspect(other)}"
  end

  defp validate_positive_integer!(_name, value) when is_integer(value) and value > 0, do: :ok

  defp validate_positive_integer!(name, value) do
    raise ArgumentError, "#{inspect(name)} must be a positive integer, got: #{inspect(value)}"
  end

  defp validate_non_negative_integer!(_name, value) when is_integer(value) and value >= 0,
    do: :ok

  defp validate_non_negative_integer!(name, value) do
    raise ArgumentError,
          "#{inspect(name)} must be a non-negative integer, got: #{inspect(value)}"
  end

  defp validate_row_set!(nil), do: :ok
  defp validate_row_set!(%RowSet{}), do: :ok

  defp validate_row_set!(other) do
    raise ArgumentError, """
    Cannot paginate #{inspect(other)}.

    The :rows option must be a %Google.Bigtable.V2.RowSet{} (see \
    MegasPinakas.row_set/1 and MegasPinakas.row_set_from_ranges/1) or nil.
    """
  end

  # ============================================================================
  # Private Helpers - Stream Implementation
  # ============================================================================

  defp init_stream(config) do
    metadata = %{
      project: config.project,
      instance: config.instance,
      table: config.table,
      batch_size: config.batch_size,
      stream_ref: make_ref()
    }

    :telemetry.execute(
      [:megas_pinakas, :stream, :start],
      %{system_time: System.system_time()},
      metadata
    )

    Map.merge(config, %{
      buffer: [],
      last_key: nil,
      keys_sorted: false,
      # The server has nothing more to send; drain the buffer and stop.
      exhausted: false,
      # The stream halted itself, as opposed to being abandoned by the consumer.
      done: false,
      # For the closing telemetry event.
      metadata: metadata,
      start_time: System.monotonic_time(),
      emitted: 0,
      batches: 0
    })
  end

  # `Stream.resource/3` runs this on both natural exhaustion and early
  # termination, and does not say which. `done: true` is only ever set by a clause
  # that halted the stream itself, so it distinguishes the two. A raise from
  # `next_rows/1` arrives here with the pre-call state, so a failed stream is
  # reported as `:cancelled` — after the `:exception` event the error clause
  # emits itself.
  defp finish_stream(%{done: true} = state), do: emit_stream_event(:stop, state)
  defp finish_stream(state), do: emit_stream_event(:cancelled, state)

  defp emit_stream_event(event, state, extra_metadata \\ %{}) do
    :telemetry.execute(
      [:megas_pinakas, :stream, event],
      %{
        duration: System.monotonic_time() - state.start_time,
        rows_emitted: state.emitted,
        batches: state.batches
      },
      Map.merge(state.metadata, extra_metadata)
    )

    :ok
  end

  # The caller's :rows_limit is satisfied.
  defp next_rows(%{remaining: 0} = state) do
    {:halt, %{state | done: true}}
  end

  defp next_rows(%{buffer: [row | rest]} = state) do
    {[row], emit_row(state, row, rest)}
  end

  defp next_rows(%{buffer: [], exhausted: true} = state) do
    {:halt, %{state | done: true}}
  end

  defp next_rows(%{buffer: []} = state) do
    case fetch_batch(state, 0) do
      :exhausted ->
        {:halt, %{state | done: true}}

      {:ok, [], _next_state} ->
        {:halt, %{state | done: true}}

      {:ok, [first | rest] = rows, next_state} ->
        # A batch shorter than the limit requested proves the row set has no more
        # rows, so the next demand halts instead of issuing an empty probe RPC.
        short_batch? = length(rows) < batch_limit(next_state)
        last_batch_key = rows |> List.last() |> MegasPinakas.row_key()

        state =
          next_state
          |> Map.put(:batches, next_state.batches + 1)
          |> persist_advanced_row_set(last_batch_key, short_batch?)

        {[first], emit_row(state, first, rest)}

      {:error, reason} ->
        # Raise rather than halt. Halting quietly would make `Enum.to_list/1`
        # return the rows fetched so far, which the caller cannot distinguish
        # from a complete result — the streaming form of the silent truncation
        # fixed in `read_rows/4`.
        Logger.warning("BigTable stream pagination error: #{inspect(reason)}")
        emit_stream_event(:exception, state, %{reason: reason})

        raise StreamError, reason: reason, last_key: state.last_key
    end
  end

  defp persist_advanced_row_set(state, _last_batch_key, true) do
    %{state | exhausted: true}
  end

  defp persist_advanced_row_set(state, last_batch_key, false) do
    case advance_state_row_set(state, last_batch_key) do
      {:ok, next_state} -> %{next_state | exhausted: false}
      :exhausted -> %{state | exhausted: true}
    end
  end

  defp emit_row(state, row, rest) do
    %{
      state
      | buffer: rest,
        last_key: MegasPinakas.row_key(row),
        emitted: state.emitted + 1,
        remaining: decrement(state.remaining)
    }
  end

  # Re-issues the batch on a transient failure. When BigTable reported a
  # `last_scanned_row_key` before failing (and no rows were buffered in that
  # RPC), advances the row set past it to prevent livelock on sparse scans.
  defp fetch_batch(state, attempt) do
    case normalize_read_result(read_batch(state)) do
      {:ok, rows, _cursor} ->
        {:ok, rows, state}

      {:error, reason, cursor} ->
        if retryable?(reason) and attempt < state.max_retries do
          retry_batch(state, attempt, reason, cursor)
        else
          {:error, reason}
        end
    end
  end

  defp retry_batch(state, attempt, reason, cursor) do
    case next_retry_state(state, cursor) do
      :exhausted ->
        :exhausted

      {:ok, next_state} ->
        Logger.warning(
          "BigTable stream batch failed, retrying (#{attempt + 1}/#{state.max_retries}): " <>
            inspect(reason)
        )

        :telemetry.execute(
          [:megas_pinakas, :stream, :retry],
          %{attempt: attempt + 1},
          Map.put(state.metadata, :reason, reason)
        )

        Process.sleep(backoff_ms(attempt))
        fetch_batch(next_state, attempt + 1)
    end
  end

  defp next_retry_state(state, cursor) when is_binary(cursor) and cursor != "" do
    advance_state_row_set(state, cursor)
  end

  defp next_retry_state(state, _cursor), do: {:ok, state}

  defp normalize_read_result({:ok, rows, cursor}), do: {:ok, rows, cursor}
  defp normalize_read_result({:ok, rows}), do: {:ok, rows, nil}
  defp normalize_read_result({:error, reason, cursor}), do: {:error, reason, cursor}
  defp normalize_read_result({:error, reason}), do: {:error, reason, nil}

  # `read_rows/4` reports an RPC failure as `{status, message}` and a failure
  # partway through the response stream as `{:incomplete_read, {status, message}}`.
  defp retryable?({:incomplete_read, reason}), do: retryable?(reason)
  defp retryable?({status, _message}) when status in @retryable_statuses, do: true
  defp retryable?(_reason), do: false

  defp backoff_ms(attempt) do
    base = min(@backoff_base_ms * Integer.pow(2, min(attempt, 10)), @backoff_cap_ms)
    half = div(base, 2)
    half + :rand.uniform(max(base - half, 1))
  end

  defp read_batch(%{project: project, instance: instance, table: table} = state) do
    opts =
      state.opts
      |> put_row_set(state.row_set)
      |> Keyword.put(:rows_limit, batch_limit(state))

    state.read_fun.(project, instance, table, opts)
  end

  defp put_row_set(opts, nil), do: opts
  defp put_row_set(opts, row_set), do: Keyword.put(opts, :rows, row_set)

  # Never request more than the caller's outstanding :rows_limit, so the last
  # batch of a limited stream does not fetch rows that will be thrown away.
  defp batch_limit(%{batch_size: batch_size, remaining: :infinity}), do: batch_size

  defp batch_limit(%{batch_size: batch_size, remaining: remaining}) when is_integer(remaining),
    do: min(batch_size, remaining)

  defp decrement(:infinity), do: :infinity
  defp decrement(n) when is_integer(n) and n > 0, do: n - 1

  # ============================================================================
  # Pagination cursor
  # ============================================================================

  # Advances the persisted row set strictly past `cursor`, returning
  # `{:ok, next_state}` or `:exhausted`.
  defp advance_state_row_set(%{row_set: row_set, keys_sorted: keys_sorted} = state, cursor) do
    case advance_row_set(row_set, cursor, keys_sorted) do
      {:ok, next_row_set, next_keys_sorted} ->
        {:ok, %{state | row_set: next_row_set, keys_sorted: next_keys_sorted}}

      :exhausted ->
        :exhausted
    end
  end

  # No row set means "all rows", so the cursor is an open-ended range starting
  # strictly after `last_key` (avoiding `last_key <> <<0>>`, which overflows the
  # 4096-byte row key limit).
  defp advance_row_set(nil, last_key, _keys_sorted) do
    range = %RowRange{start_key: {:start_key_open, last_key}, end_key: nil}
    {:ok, MegasPinakas.row_set_from_ranges([range]), true}
  end

  # A RowSet with neither keys nor ranges also means "all rows".
  defp advance_row_set(%RowSet{row_keys: [], row_ranges: []}, last_key, keys_sorted) do
    advance_row_set(nil, last_key, keys_sorted)
  end

  defp advance_row_set(%RowSet{row_keys: keys, row_ranges: ranges}, last_key, keys_sorted) do
    # Sort keys once on first advance so subsequent batches drop consumed keys
    # from the head in O(batch_size) instead of O(K^2/B) full scans.
    remaining_keys =
      if keys_sorted do
        Enum.drop_while(keys, &(&1 <= last_key))
      else
        keys
        |> Enum.filter(&(&1 > last_key))
        |> Enum.sort()
      end

    remaining_ranges = advance_ranges(ranges, last_key)

    if remaining_keys == [] and remaining_ranges == [] do
      :exhausted
    else
      {:ok, %RowSet{row_keys: remaining_keys, row_ranges: remaining_ranges}, true}
    end
  end

  # Drops ranges already fully consumed and raises the start bound of the rest.
  defp advance_ranges(ranges, last_key) do
    ranges
    |> Enum.reject(&range_consumed?(&1, last_key))
    |> Enum.map(&advance_range(&1, last_key))
  end

  # Empty end_key means unbounded in the BigTable proto, never "ends at <<>>".
  defp range_consumed?(%{end_key: {:end_key_open, ""}}, _last_key), do: false
  defp range_consumed?(%{end_key: {:end_key_closed, ""}}, _last_key), do: false
  defp range_consumed?(%{end_key: {:end_key_open, end_key}}, last_key), do: end_key <= last_key
  defp range_consumed?(%{end_key: {:end_key_closed, end_key}}, last_key), do: end_key <= last_key
  defp range_consumed?(_range, _last_key), do: false

  # Only ever raises the start bound. Rewriting a start that is already past
  # `last_key` would widen the range and re-read rows the caller never asked for.
  defp advance_range(%{start_key: start_key} = range, last_key) do
    if start_at_or_before?(start_key, last_key) do
      %{range | start_key: {:start_key_open, last_key}}
    else
      range
    end
  end

  defp start_at_or_before?(nil, _last_key), do: true
  defp start_at_or_before?({:start_key_closed, start_key}, last_key), do: start_key <= last_key
  defp start_at_or_before?({:start_key_open, start_key}, last_key), do: start_key <= last_key
end
