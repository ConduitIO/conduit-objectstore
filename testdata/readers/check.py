"""Reads the typed Parquet objects written by TestTyped_WriteSample with two
readers that share no code with arrow-go (DuckDB, and PyArrow's C++ reader),
so a bug symmetric between our writer and our Go reader cannot hide.

  OBJECTSTORE_SAMPLE_DIR=/tmp/s go test ./format -run WriteSample
  docker run --rm -v /tmp/s:/s -v $PWD/testdata/readers:/r python:3.12-slim \
    sh -c 'pip install -q pyarrow duckdb && python /r/check.py /s'
"""
import glob, sys
import duckdb, pyarrow.parquet as pq

for f in sorted(glob.glob(sys.argv[1] + "/*.parquet")):
    t = pq.read_table(f)
    names = t.schema.names
    assert names[:7] == ["id", "amount", "placed", "status", "ref", "note", "tags"], names
    assert names[7] == "_conduit_before" and names[8] == "_conduit_op", names
    assert t.column("_conduit_op").to_pylist() == ["create", "update", "delete"]
    assert t.column("id").to_pylist() == [1, 2, None]
    amt = t.column("amount").to_pylist()
    assert str(amt[0]) == "123.45" and amt[2] is None, amt
    assert str(t.schema.field("amount").type) == "decimal128(10, 2)", t.schema.field("amount").type
    assert str(t.schema.field("placed").type).startswith("timestamp[us, tz=UTC]"), t.schema.field("placed").type
    assert t.column("status").to_pylist()[:2] == ["NEW", "PAID"]
    assert t.column("tags").to_pylist()[0] == ["a", "b"]
    rows = duckdb.sql(f"select id, cast(amount as varchar), _conduit_op, status from read_parquet('{f}') order by _conduit_row").fetchall()
    assert rows[0] == (1, "123.45", "create", "NEW"), rows
    assert rows[2][0] is None and rows[2][2] == "delete", rows
    typ = duckdb.sql(f"select typeof(ref) from read_parquet('{f}') limit 1").fetchall()[0][0]
    assert typ.upper() == "UUID", typ
    print("ok", f.split("/")[-1], "ref type", typ)
