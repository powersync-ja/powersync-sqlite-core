These fixtures use zstd dictionary compression for UTF-8 JSON row data.

- `dictionary1.bin` and `dictionary2.bin` are 1 KiB dictionaries trained on separate sets of 200 JSON objects. Both deliberately use numeric dictionary id 32768, to verify that protocol UUIDs select dictionaries.
- `row1.zstd` decodes with dictionary 1 to `{"col":"compressed 1 café 世界"}`.
- `row2.zstd` decodes with dictionary 2 to `{"col":"compressed 2 café 世界"}`.
- `plain.zstd` and `unknown-size.zstd` decode without a dictionary to `{"col":"no dictionary"}`. The latter omits the frame content size.

The files are shared by the Rust decoder tests and Dart sync integration tests.

### Decoder integration fixtures

The focused Rust tests cover our use of the streaming decoder: optional content
size, concatenated frames, multiple output-buffer fills, dictionary attachment,
incomplete input, and conversion to UTF-8. The Dart tests cover protocol
selection, dictionary persistence/lifetimes, and checkpoint rollback.

- `concatenated.zstd` decodes without a dictionary to the same JSON as `row1.zstd`.
  Its two frames split a UTF-8 character, so output must be combined before
  conversion to a string.
- `row1-no-dictionary-id.zstd` requires dictionary 1 and decodes to the same JSON
  as `row1.zstd`, but omits the numeric dictionary ID. The protocol UUID must
  select the dictionary even when both dictionaries are announced and an
  operation overrides the chunk default.
- `large.zstd` decodes without a dictionary to `large.json` (27,010 UTF-8 bytes),
  requiring multiple fills of the decoder's 8192-byte output buffer.
- `invalid-utf8.zstd` is a valid frame whose decoded bytes are not valid UTF-8.

The incomplete-second-frame tests concatenate `plain.zstd` with a truncated copy
of itself. This makes the first frame a complete valid JSON row, so ignoring the
second frame would incorrectly succeed, including in the checkpoint apply test.

### Compression performance corpus

`zstd_benchmark/rows.jsonl` contains 256 distinct synthetic maintenance records,
632–802 bytes each, including UUIDs, serial numbers, hashes, timestamps, numeric
measurements, nested structures, and varied maintenance notes. It contains no
repeated filler padding. The 8 KiB dictionary was trained on 1024 separate records
from the same distribution, using a different seed from the benchmark corpus.

`zstd.frames` and `dictionary.frames` contain the same records independently
compressed at level 3, without and with the dictionary, respectively. Each frame
is prefixed with its byte length as a little-endian uint32. These prefixes are
fixture framing only and are not persisted to the oplog. `stats.json` records the
corpus sizes: 183297 plaintext bytes, 121372 compressed bytes (1.51x), and 52029
dictionary-compressed bytes (3.52x), excluding the dictionary itself.

The Dart performance tests repeat this corpus across a larger oplog. Repeating
independently compressed frames cannot improve their compression ratio. All
encodings use the same row IDs, keys, bucket layout, and payloads. Dictionary
storage follows the per-bucket model. The `sync_local_performance_test.dart`
comparison excludes fixture loading and database population; timing and VFS
counters cover checkpoint apply and commit.

`sync_compression_benchmark_test.dart` measures the full client pipeline: receiving
prebuilt BSON chunks and persisting oplog data through the sync protocol, then
applying the checkpoint into managed physical tables. It measures CPU and wall
time on SQLite's native `memdb` VFS, without Dart VFS callbacks, and counts I/O in
separate tracking-VFS runs. It reports persistence, apply, and their total. Fixture
loading and server-message preparation are excluded. Both benchmarks check row
counts and decoded payloads outside the measurements. See `dart/README.md` for
benchmark commands and measurement details.
