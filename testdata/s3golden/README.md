# S3 golden files

Bytes and directories recorded from `ConduitIO/conduit-connector-s3` at commit
`fc9c0d4` (`destination/format`, `destination/partitioner`, before any code moved), by
`gen_test.go.txt` (a test file; drop the `.txt`, put it in a package of that repository
and run `GOLDEN_OUT=<dir> go test -run TestGen`).

`golden_test.go` at the module root pins the lifted `format` and `partitioner` packages to
these files. A change that alters a byte of an object or a directory an existing
`builtin:s3` pipeline writes fails it. Do not regenerate these files to make a test pass:
a different byte is a different object layout for existing users, which needs a design doc.

Parquet goldens use one metadata entry per record because `xitongsys/parquet-go` writes map
entries in map iteration order.
