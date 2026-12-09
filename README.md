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
| `schemamap` | Avro schema to Arrow schema and values to Arrow builders, shared with the Iceberg connector. Written against `iskorotkov/avro`, never `arrow/avro`. |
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

## Typed Parquet

`format.parquet.layout: typed` (`format.Encoder.WithTyped`) writes the record's After fields as top-level typed
columns, from the schema attached to the record, plus `_conduit_op`, `_conduit_ts`, `_conduit_position`,
`_conduit_writer`, `_conduit_seq`, `_conduit_row`, `_conduit_written_at` and, opt-in, `_conduit_before`. Every payload
column is optional (a delete row is all nulls; `_conduit_op` says why). A value that does not fit its type, a field
the schema lacks, a record without a schema and a payload that is not structured data are refused with a coded
error, never coerced. `testdata/readers/check.py` reads the output with DuckDB and PyArrow.

## Compatibility with `builtin:s3`

`golden_test.go` pins the bytes, extensions, content types and directories that
`conduit-connector-s3` writes today (`testdata/s3golden`, recorded at `fc9c0d4`). Do not regenerate them to make
a test pass.

## Development

```sh
make test lint
```

Every `// guard: <name> tests=<regexp>` marker is mutation-tested in CI: the named test must fail without the guard.

## Stores and the conformance suite

| Package | Store | Commit point |
| --- | --- | --- |
| `gocloudstore` | GCS over `gocloud.dev/blob` | `Writer.Close` with `DoesNotExist` (a multi-chunk resumable upload is not an object until it returns) |
| `azurestore` | Azure Blob over native `azblob` | one `Put Blob` with `If-None-Match: *` and the request MD5; bounded to 200 MiB so the block-list path is never used |

An existing object under the key is the writer's own earlier attempt (its response was lost) only when its size and a
checksum the service computed equal the body's: `AlreadyIdentical`. Anything else is `key_exists`; a read-back failure
is an error. `conformance.Run` is the suite every store passes; the emulator tests need
`OBJECTSTORE_GCS_ENDPOINT` (fake-gcs-server) and `OBJECTSTORE_AZURITE_ENDPOINT` (Azurite) and skip without them.
Emulators are the protocol oracle only; a green run is not evidence about the real services.
