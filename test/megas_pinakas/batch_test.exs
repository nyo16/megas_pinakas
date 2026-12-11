defmodule MegasPinakas.BatchTest do
  use ExUnit.Case, async: true

  alias MegasPinakas.Batch
  alias MegasPinakas.Row

  describe "new/0" do
    test "creates an empty batch" do
      batch = Batch.new()

      assert %Batch{entries: []} = batch
    end
  end

  describe "add/2 with Row struct" do
    test "adds a Row to the batch" do
      row = Row.new("user#123") |> Row.put_string("cf", "name", "John")

      batch = Batch.new() |> Batch.add(row)

      assert Batch.size(batch) == 1
      [entry] = Batch.to_entries(batch)
      assert entry.row_key == "user#123"
      assert length(entry.mutations) == 1
    end

    test "adds multiple rows in order" do
      row1 = Row.new("user#1") |> Row.put_string("cf", "name", "Alice")
      row2 = Row.new("user#2") |> Row.put_string("cf", "name", "Bob")

      batch =
        Batch.new()
        |> Batch.add(row1)
        |> Batch.add(row2)

      assert Batch.size(batch) == 2
      [e1, e2] = Batch.to_entries(batch)
      assert e1.row_key == "user#1"
      assert e2.row_key == "user#2"
    end
  end

  describe "add/3 with row_key and mutations" do
    test "adds a row with inline mutations" do
      mutation = MegasPinakas.set_cell("cf", "name", "John")

      batch = Batch.new() |> Batch.add("user#123", [mutation])

      assert Batch.size(batch) == 1
      [entry] = Batch.to_entries(batch)
      assert entry.row_key == "user#123"
      assert length(entry.mutations) == 1
    end

    test "adds multiple mutations per row" do
      mutations = [
        MegasPinakas.set_cell("cf", "name", "John"),
        MegasPinakas.set_cell("cf", "age", "30")
      ]

      batch = Batch.new() |> Batch.add("user#123", mutations)

      [entry] = Batch.to_entries(batch)
      assert length(entry.mutations) == 2
    end
  end

  describe "add_all/2" do
    test "adds multiple rows at once" do
      rows = [
        Row.new("user#1") |> Row.put_string("cf", "name", "Alice"),
        Row.new("user#2") |> Row.put_string("cf", "name", "Bob"),
        Row.new("user#3") |> Row.put_string("cf", "name", "Charlie")
      ]

      batch = Batch.new() |> Batch.add_all(rows)

      assert Batch.size(batch) == 3
    end

    test "preserves insertion order" do
      rows = [
        Row.new("user#1") |> Row.put_string("cf", "name", "First"),
        Row.new("user#2") |> Row.put_string("cf", "name", "Second"),
        Row.new("user#3") |> Row.put_string("cf", "name", "Third")
      ]

      batch = Batch.new() |> Batch.add_all(rows)
      keys = Batch.row_keys(batch)

      assert keys == ["user#1", "user#2", "user#3"]
    end

    test "handles empty list" do
      batch = Batch.new() |> Batch.add_all([])

      assert Batch.empty?(batch) == true
    end
  end

  describe "to_entries/1" do
    test "returns entries in insertion order" do
      batch =
        Batch.new()
        |> Batch.add(Row.new("first") |> Row.put_string("cf", "col", "1"))
        |> Batch.add(Row.new("second") |> Row.put_string("cf", "col", "2"))
        |> Batch.add(Row.new("third") |> Row.put_string("cf", "col", "3"))

      entries = Batch.to_entries(batch)

      assert length(entries) == 3
      [e1, e2, e3] = entries
      assert e1.row_key == "first"
      assert e2.row_key == "second"
      assert e3.row_key == "third"
    end

    test "returns empty list for empty batch" do
      batch = Batch.new()

      assert Batch.to_entries(batch) == []
    end
  end

  describe "size/1" do
    test "returns zero for empty batch" do
      assert Batch.size(Batch.new()) == 0
    end

    test "returns correct count" do
      batch =
        Batch.new()
        |> Batch.add(Row.new("r1") |> Row.put_string("cf", "c", "v"))
        |> Batch.add(Row.new("r2") |> Row.put_string("cf", "c", "v"))

      assert Batch.size(batch) == 2
    end
  end

  describe "empty?/1" do
    test "returns true for new batch" do
      assert Batch.empty?(Batch.new()) == true
    end

    test "returns false after adding" do
      batch = Batch.new() |> Batch.add(Row.new("key") |> Row.put_string("cf", "c", "v"))

      assert Batch.empty?(batch) == false
    end
  end

  describe "mutation_count/1" do
    test "returns zero for empty batch" do
      assert Batch.mutation_count(Batch.new()) == 0
    end

    test "counts mutations across all rows" do
      batch =
        Batch.new()
        |> Batch.add(
          Row.new("r1")
          |> Row.put_string("cf", "c1", "v1")
          |> Row.put_string("cf", "c2", "v2")
        )
        |> Batch.add(
          Row.new("r2")
          |> Row.put_string("cf", "c1", "v1")
        )

      assert Batch.mutation_count(batch) == 3
    end
  end

  describe "row_keys/1" do
    test "returns empty list for empty batch" do
      assert Batch.row_keys(Batch.new()) == []
    end

    test "returns keys in insertion order" do
      batch =
        Batch.new()
        |> Batch.add(Row.new("z") |> Row.put_string("cf", "c", "v"))
        |> Batch.add(Row.new("a") |> Row.put_string("cf", "c", "v"))
        |> Batch.add(Row.new("m") |> Row.put_string("cf", "c", "v"))

      assert Batch.row_keys(batch) == ["z", "a", "m"]
    end
  end

  describe "clear/1" do
    test "removes all entries" do
      batch =
        Batch.new()
        |> Batch.add(Row.new("r1") |> Row.put_string("cf", "c", "v"))
        |> Batch.add(Row.new("r2") |> Row.put_string("cf", "c", "v"))

      cleared = Batch.clear(batch)

      assert Batch.empty?(cleared) == true
      assert Batch.size(cleared) == 0
    end
  end

  describe "chaining operations" do
    test "supports fluent API with mixed add types" do
      row1 = Row.new("user#1") |> Row.put_string("cf", "name", "Alice")
      mutation = MegasPinakas.set_cell("cf", "name", "Bob")

      batch =
        Batch.new()
        |> Batch.add(row1)
        |> Batch.add("user#2", [mutation])

      assert Batch.size(batch) == 2
      assert Batch.row_keys(batch) == ["user#1", "user#2"]
    end
  end

  describe "chunk_entries/2" do
    defp entry(key, n) do
      %{row_key: key, mutations: List.duplicate(MegasPinakas.set_cell("cf", "c", "v"), n)}
    end

    test "returns no chunks for no entries" do
      assert Batch.chunk_entries([], 100) == []
    end

    test "keeps a batch within the limit as a single chunk" do
      entries = [entry("a", 40), entry("b", 60)]

      assert Batch.chunk_entries(entries, 100) == [entries]
    end

    test "starts a new chunk when the next entry would exceed the limit" do
      a = entry("a", 60)
      b = entry("b", 50)
      c = entry("c", 50)

      assert Batch.chunk_entries([a, b, c], 100) == [[a], [b, c]]
    end

    test "never splits a single entry, even one over the limit" do
      small = entry("small", 1)
      huge = entry("huge", 150)

      assert Batch.chunk_entries([small, huge, small], 100) == [[small], [huge], [small]]
    end

    test "preserves insertion order across chunks" do
      entries = for i <- 1..7, do: entry("k#{i}", 3)

      chunks = Batch.chunk_entries(entries, 7)

      assert Enum.map(chunks, &length/1) == [2, 2, 2, 1]
      assert List.flatten(chunks) == entries
    end
  end

  describe "write/5 chunking, rebasing, halt-on-error, and pre-validation" do
    test "returns {:ok, []} for an empty batch without calling write_fun" do
      never = fn _, _, _, _, _ -> flunk("write_fun should not be called") end

      assert Batch.write(Batch.new(), "p", "i", "t", write_fun: never) == {:ok, []}
    end

    test "splits across chunks, preserves order, and rebases result indexes" do
      test_pid = self()

      write_fun = fn _p, _i, _t, chunk, _opts ->
        send(test_pid, {:chunk, Enum.map(chunk, & &1.row_key)})

        entries =
          chunk
          |> Enum.with_index()
          |> Enum.map(fn {_e, idx} ->
            %Google.Bigtable.V2.MutateRowsResponse.Entry{
              index: idx,
              status: %Google.Rpc.Status{code: 0}
            }
          end)

        {:ok, entries}
      end

      batch =
        Enum.reduce(1..5, Batch.new(), fn i, b ->
          Batch.add(b, "k#{i}", [
            MegasPinakas.set_cell("cf", "a", "1"),
            MegasPinakas.set_cell("cf", "b", "2")
          ])
        end)

      assert {:ok, results} =
               Batch.write(batch, "p", "i", "t", write_fun: write_fun, chunk_limit: 4)

      assert Enum.map(results, & &1.index) == [0, 1, 2, 3, 4]
      assert_received {:chunk, ["k1", "k2"]}
      assert_received {:chunk, ["k3", "k4"]}
      assert_received {:chunk, ["k5"]}
    end

    test "halts on first chunk error and does not send later chunks" do
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      write_fun = fn _p, _i, _t, chunk, _opts ->
        n = Agent.get_and_update(calls, &{&1, &1 + 1})

        case n do
          0 ->
            {:ok,
             Enum.with_index(chunk)
             |> Enum.map(fn {_, idx} ->
               %Google.Bigtable.V2.MutateRowsResponse.Entry{index: idx}
             end)}

          1 ->
            {:error, {:unavailable, "chunk 2 failed"}}
        end
      end

      batch =
        Enum.reduce(1..3, Batch.new(), fn i, b ->
          Batch.add(b, "k#{i}", [MegasPinakas.set_cell("cf", "a", "1")])
        end)

      assert Batch.write(batch, "p", "i", "t", write_fun: write_fun, chunk_limit: 1) ==
               {:error, {:unavailable, "chunk 2 failed"}}

      assert Agent.get(calls, & &1) == 2
    end

    test "rejects 0-mutation and oversized entries before issuing the first chunk" do
      never = fn _, _, _, _, _ -> flunk("write_fun must not run when validation fails") end
      m = MegasPinakas.set_cell("cf", "c", "v")

      empty_entry_batch =
        Batch.new()
        |> Batch.add("ok", [m])
        |> Batch.add("empty", [])

      assert_raise ArgumentError, ~r/has 0 mutations/, fn ->
        Batch.write(empty_entry_batch, "p", "i", "t", write_fun: never, chunk_limit: 2)
      end

      oversized_batch =
        Batch.new()
        |> Batch.add("ok", [m])
        |> Batch.add("huge", [m, m, m])

      assert_raise ArgumentError, ~r/exceeding the 2-mutation/, fn ->
        Batch.write(oversized_batch, "p", "i", "t", write_fun: never, chunk_limit: 2)
      end
    end
  end
end
