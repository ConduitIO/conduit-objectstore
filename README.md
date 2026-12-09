# conduit-objectstore

The shared core of Conduit's object-storage destination connectors: S3, GCS and Azure Blob.
A library. It contains no connector.

Design: [`docs/design-documents/20261203-gcs-azure-parquet-object-storage.md`](https://github.com/ConduitIO/conduit/blob/main/docs/design-documents/20261203-gcs-azure-parquet-object-storage.md)
in ConduitIO/conduit.

| Package | What it holds |
| --- | --- |
| `codes` | Stable error codes, `<family>.destination.<code>`. |
| `format` | `json`, `bytearray` and `parquet` (the `opencdc` layout) encoders and the per-record checks. Lifted from `conduit-connector-s3`. |
| `partitioner` | `default`, `field`, `time`, `hourly`, `daily`, Joda `path.format` subset, Hive-style escaping. Lifted from `conduit-connector-s3`. |
| `keys` | Object naming `<prefix>/<dir>/<UnixNano>-<writerid>-<counter>.<ext>` and per-store key rules. |
| `store` | The `Store` interface a backend implements: one conditional create, a size bound, key rules. |
| `writer` | Groups a batch into objects, stores them, and returns the count of records that are durably stored. |

## The stored-count rule

`writer.Writer.Write` returns `n`, and the engine acks records `[0, n)`:

```text
n = min { index(r) : r is in the batch and not durably stored }
```

A record is durably stored only when `Store.PutIfAbsent` returned `Created` or `AlreadyIdentical` for the
object holding it. `TestWriterProperty_StoredPrefix` proves it for every failure point (any batch, grouping,
rollover bounds, refused record and failing call). Records after `n` may be stored too; they are delivered again
on redelivery: a duplicate, never a loss.

## Compatibility with `builtin:s3`

`golden_test.go` pins the bytes, extensions, content types and directories that
`conduit-connector-s3` writes today (`testdata/s3golden`, recorded at `fc9c0d4`). Do not regenerate them to make
a test pass.

## Development

```sh
make test lint
```

Every `// guard: <name> tests=<regexp>` marker is mutation-tested in CI: the named test must fail without the guard.
