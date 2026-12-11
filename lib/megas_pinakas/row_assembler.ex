defmodule MegasPinakas.RowAssembler do
  @moduledoc """
  Assembles a BigTable `ReadRows` chunk stream into `Row` structs.

  `ReadRows` does not return rows. It returns a stream of `CellChunk`s that must
  be folded into rows by a small state machine, because a single row may span
  many chunks and a single chunk may complete a row.

  `reduce_all/1` consumes the whole stream eagerly and returns `{:ok, [Row.t()]}`
  or `{:error, {:incomplete_read, reason}}`. It is used by
  `MegasPinakas.read_rows/4`, which `MegasPinakas.Streaming` in turn calls once
  per batch. `apply_chunk/2` exposes the state machine itself.

  ## Chunk protocol

  Three parts of the wire protocol are easy to get wrong, because proto3 gives
  unset `bytes` fields the value `""` rather than `nil`:

    * **`row_key` appears only on a row's first chunk.** Later chunks carry `""`.
      Treating `""` as present assigns the empty key to every continuation chunk.
    * **`family_name` and `qualifier` are only sent when they change.** A second
      cell in the same family arrives with `family_name: nil`, so the current
      family and qualifier have to be carried in the state.
    * **A value split across chunks sets `value_size > 0`** on every chunk but
      the last. Each fragment must be concatenated into one cell, not recorded as
      a separate cell.
    * **Every other chunk is a cell.** There is no bare "commit marker": a chunk
      with no family, no qualifier and an empty value is a real cell whose
      column is inherited from the previous chunk (a second version of an
      empty-valued column, or any version under `strip_value_filter`).

  The BigTable emulator exercises none of these: it sets `row_key` on every
  chunk and never splits values. They are covered by unit tests built from
  synthetic chunk sequences that mirror the documented protocol.
  """

  require Logger

  alias Google.Bigtable.V2.Cell
  alias Google.Bigtable.V2.Column
  alias Google.Bigtable.V2.Family
  alias Google.Bigtable.V2.ReadRowsResponse
  alias Google.Bigtable.V2.Row
  alias MegasPinakas.Response

  @type state :: %{
          row_key: binary() | nil,
          family: String.t() | nil,
          qualifier: binary() | nil,
          cells: [map()],
          partial: map() | nil
        }

  @empty_state %{row_key: nil, family: nil, qualifier: nil, cells: [], partial: nil}

  @doc """
  Returns the initial assembler state.
  """
  @spec new() :: state()
  def new, do: @empty_state

  # ==========================================================================
  # Eager
  # ==========================================================================

  @doc """
  Consumes an entire chunk stream into a list of rows.

  Returns `{:error, {:incomplete_read, reason}}` if the stream fails partway
  through or ends mid-row (`:uncommitted_row`), rather than `{:ok, partial_rows}`
  — a truncated result the caller cannot distinguish from a complete one. A gRPC
  failure is normalized to `{status_atom, message}` via
  `MegasPinakas.Response.normalize_reason/1`.
  """
  @spec reduce_all(Enumerable.t()) :: {:ok, [%Row{}]} | {:error, term()}
  def reduce_all(stream) do
    case reduce_all_with_cursor(stream) do
      {:ok, rows, _cursor} -> {:ok, rows}
      {:error, reason, _cursor} -> {:error, reason}
    end
  end

  @doc false
  @spec reduce_all_with_cursor(Enumerable.t()) ::
          {:ok, [%Row{}], binary() | nil} | {:error, term(), binary() | nil}
  def reduce_all_with_cursor(stream) do
    case Enum.reduce_while(stream, {:ok, {[], new(), nil}}, &reduce_element/2) do
      {:ok, {rows, @empty_state, cursor}} ->
        {:ok, Enum.reverse(rows), cursor}

      {:ok, {_rows, _partial_state, cursor}} ->
        {:error, {:incomplete_read, :uncommitted_row}, cursor}

      {:error, reason, cursor} ->
        {:error, reason, cursor}
    end
  end

  defp reduce_element(
         {:ok, %ReadRowsResponse{chunks: chunks, last_scanned_row_key: last_scanned}},
         {:ok, {rows, state, cursor}}
       ) do
    case collect_chunks(chunks, rows, state) do
      {:ok, next_rows, next_state} ->
        next_cursor = update_safe_cursor(cursor, last_scanned, next_rows, next_state)
        {:cont, {:ok, {next_rows, next_state, next_cursor}}}

      {:error, reason} ->
        {:halt, {:error, {:incomplete_read, reason}, cursor}}
    end
  end

  # Only emitted when `:return_headers` is set, which this library never does.
  # Skipped rather than treated as a failure so enabling it cannot break reads.
  defp reduce_element({:trailers, _trailers}, acc), do: {:cont, acc}

  defp reduce_element({:error, reason}, {:ok, {_rows, _state, cursor}}) do
    Logger.warning("BigTable read_rows stream error: #{inspect(reason)}")
    {:halt, {:error, {:incomplete_read, Response.normalize_reason(reason)}, cursor}}
  end

  # An unrecognised element means the response shape changed underneath us. Fail
  # loudly — continuing would drop data and report success.
  defp reduce_element(unexpected, {:ok, {_rows, _state, cursor}}) do
    Logger.warning("BigTable read_rows unexpected chunk: #{inspect(unexpected)}")
    {:halt, {:error, {:unexpected_read_rows_chunk, unexpected}, cursor}}
  end

  defp collect_chunks(chunks, rows, state) do
    Enum.reduce_while(chunks, {:ok, rows, state}, fn chunk, {:ok, acc_rows, acc_state} ->
      case apply_chunk(chunk, acc_state) do
        {:row, row, next_state} -> {:cont, {:ok, [row | acc_rows], next_state}}
        {:cont, next_state} -> {:cont, {:ok, acc_rows, next_state}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  # Only advance the retry cursor when no committed or in-flight rows exist in
  # the current RPC: `last_scanned_row_key` reflects filtered-out rows, so
  # advancing past it when `rows == []` and `state == @empty_state` can never
  # skip an undelivered committed row.
  defp update_safe_cursor(_cursor, last_scanned, [], @empty_state)
       when is_binary(last_scanned) and last_scanned != "" do
    last_scanned
  end

  defp update_safe_cursor(cursor, _last_scanned, _rows, _state), do: cursor

  # ==========================================================================
  # Shared state machine
  # ==========================================================================

  @doc """
  Applies one `CellChunk` to the assembler state.

  Returns `{:row, row, next_state}` when the chunk commits a row, or
  `{:cont, next_state}` when the row is still being assembled.
  """
  @spec apply_chunk(struct(), state()) ::
          {:row, %Row{}, state()} | {:cont, state()} | {:error, :malformed_commit_row}
  def apply_chunk(chunk, state) do
    case chunk.row_status do
      # Discards the partially-assembled row; the server will resend it.
      {:reset_row, true} ->
        {:cont, new()}

      {:commit_row, true} ->
        state = state |> track_row_key(chunk) |> accumulate(chunk)

        if valid_commit_state?(state) do
          {:row, build_row(state.row_key, state.cells), new()}
        else
          {:error, :malformed_commit_row}
        end

      _other ->
        {:cont, state |> track_row_key(chunk) |> accumulate(chunk)}
    end
  end

  defp valid_commit_state?(%{row_key: row_key, partial: nil, cells: cells})
       when is_binary(row_key) and row_key != "" do
    Enum.all?(cells, fn %{family: family, qualifier: qualifier} ->
      is_binary(family) and is_binary(qualifier)
    end)
  end

  defp valid_commit_state?(_state), do: false

  # `row_key` is only set on a row's first chunk; proto3 renders the rest as "".
  defp track_row_key(state, %{row_key: key}) when is_binary(key) and key != "" do
    %{state | row_key: key}
  end

  defp track_row_key(state, _chunk), do: state

  defp accumulate(state, chunk) do
    state = state |> track_family(chunk) |> track_qualifier(chunk)

    # Continuation of a value split across chunks: prepend fragment onto an
    # iodata list and flatten once on the final fragment (O(n) instead of O(n^2)).
    # Single-chunk cells stay plain binaries with zero list allocation.
    cell =
      case state.partial do
        nil -> new_cell(state, chunk)
        partial -> %{partial | value: [chunk.value || "" | partial.value]}
      end

    settle(state, cell, chunk)
  end

  # `value_size > 0` means more fragments of this value are still coming.
  defp settle(state, %{value: value} = cell, %{value_size: value_size}) when value_size > 0 do
    partial = if is_list(value), do: cell, else: %{cell | value: [value]}
    %{state | partial: partial}
  end

  defp settle(state, %{value: frags} = cell, _chunk) when is_list(frags) do
    completed = %{cell | value: frags |> Enum.reverse() |> IO.iodata_to_binary()}
    %{state | partial: nil, cells: [completed | state.cells]}
  end

  defp settle(state, cell, _chunk) do
    %{state | partial: nil, cells: [cell | state.cells]}
  end

  # Family and qualifier are only sent when they change, so they persist across
  # cells within a row. Changing family clears qualifier so a new family cannot
  # silently inherit the previous family's qualifier.
  defp track_family(%{family: current} = state, %{family_name: %{value: family}})
       when family != current do
    %{state | family: family, qualifier: nil}
  end

  defp track_family(state, %{family_name: %{value: family}}), do: %{state | family: family}
  defp track_family(state, _chunk), do: state

  defp track_qualifier(state, %{qualifier: %{value: qualifier}}) do
    %{state | qualifier: qualifier}
  end

  defp track_qualifier(state, _chunk), do: state

  defp new_cell(state, chunk) do
    %{
      family: state.family,
      qualifier: state.qualifier,
      timestamp: chunk.timestamp_micros,
      value: chunk.value || "",
      labels: chunk.labels
    }
  end

  # Single pass: group cells by {family, qualifier} while reversing the
  # prepend-accumulated list, so cells stay in the order the server sent them
  # (newest timestamp first) and no O(n^2) concatenation is needed.
  defp build_row(key, cells) do
    grouped =
      Enum.reduce(cells, %{}, fn cell, acc ->
        bigtable_cell = %Cell{
          timestamp_micros: cell.timestamp,
          value: cell.value,
          labels: cell.labels || []
        }

        Map.update(acc, {cell.family, cell.qualifier}, [bigtable_cell], &[bigtable_cell | &1])
      end)

    families =
      grouped
      |> Enum.group_by(fn {{family, _qualifier}, _cells} -> family end)
      |> Enum.map(fn {family, entries} ->
        columns =
          entries
          |> Enum.map(fn {{_family, qualifier}, column_cells} ->
            %Column{qualifier: qualifier, cells: column_cells}
          end)
          |> Enum.sort_by(& &1.qualifier)

        %Family{name: family, columns: columns}
      end)
      |> Enum.sort_by(& &1.name)

    %Row{key: key, families: families}
  end
end
