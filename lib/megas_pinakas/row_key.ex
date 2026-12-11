defmodule MegasPinakas.RowKey do
  @moduledoc false

  # Shared row-key parsing for the modules that encode a trailing segment into
  # the key: `MegasPinakas.CounterTTL` (`<key>#<bucket_timestamp>`) and
  # `MegasPinakas.TimeSeries` (`<metric_id>#<reverse_timestamp>`). Both need the
  # same split, and only differ in how they interpret the trailing segment.

  @separator "#"

  @doc """
  Splits a row key into `{:ok, {prefix, suffix}}` on the last `#`, or `:error`
  when the key contains no `#` separator.

  Separators inside the prefix are preserved, so `"api#v1#endpoint#123"` yields
  `{:ok, {"api#v1#endpoint", "123"}}`.
  """
  @spec split_suffix(String.t()) :: {:ok, {String.t(), String.t()}} | :error
  def split_suffix(row_key) when is_binary(row_key) do
    case String.split(row_key, @separator) do
      [_single] ->
        :error

      parts ->
        [suffix | reversed_prefix] = Enum.reverse(parts)

        prefix =
          reversed_prefix
          |> Enum.reverse()
          |> Enum.join(@separator)

        {:ok, {prefix, suffix}}
    end
  end
end
