These fixtures use zstd dictionary compression for UTF-8 JSON row data.

- `dictionary1.bin` and `dictionary2.bin` are 1 KiB dictionaries trained on separate sets of 200 JSON objects. Both deliberately use numeric dictionary id 32768, to verify that protocol UUIDs select dictionaries.
- `row1.zstd` decodes with dictionary 1 to `{"col":"compressed 1 café 世界"}`.
- `row2.zstd` decodes with dictionary 2 to `{"col":"compressed 2 café 世界"}`.
- `plain.zstd` and `unknown-size.zstd` decode without a dictionary to `{"col":"no dictionary"}`. The latter omits the frame content size.

The files are shared by the Rust decoder tests and Dart sync integration tests.
