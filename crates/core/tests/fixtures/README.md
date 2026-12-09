These fixtures use zstd dictionary compression for UTF-8 JSON row data.

- `dictionary1.bin` and `dictionary2.bin` are 1 KiB dictionaries trained on separate sets of 200 JSON objects. Both deliberately use numeric dictionary id 32768, to verify that protocol UUIDs select dictionaries.
- `row1.zstd` decodes with dictionary 1 to `{"col":"compressed 1 café 世界"}`.
- `row2.zstd` decodes with dictionary 2 to `{"col":"compressed 2 café 世界"}`.
- `plain.zstd` and `unknown-size.zstd` decode without a dictionary to `{"col":"no dictionary"}`. The latter omits the frame content size.

The files are shared by the Rust decoder tests and Dart sync integration tests.

### Zstd feature permutations

`zstd_features/cases.json` describes precomputed frames and their expected decoded
JSON. Both the Rust streaming decoder test and BSON sync tests consume this same
matrix; running them requires no compressor or extra tools.

The matrix varies dictionary selection (none, dictionary 1, dictionary 2), frame
dictionary IDs (present or omitted), content size, checksums, raw blocks, and
single versus concatenated frames. The two dictionaries share numeric ID 32768
but have different contents. The BSON tests exercise both chunk defaults and
operation overrides while both dictionaries are announced, so a frame's numeric
ID cannot accidentally select a protocol dictionary.

Additional cases cover explicit zero IDs, a four-byte matching ID, missing and
mismatched dictionary IDs (including on raw blocks and in a later frame), mixed
frame options, skippable frames, invalid UTF-8, trailing garbage, truncated second
frames, and corrupt second-frame checksums. Concatenated frames split a UTF-8
character between frames. Large compressed/raw payloads and a raw/RLE/raw block
sequence exercise multiple fills of the decoder's 8192-byte output buffer.

`raw` fixtures explicitly contain raw Zstd blocks. `compressed` fixtures were
produced by the reference compressor, which may itself choose raw blocks for
small inputs. The large compressed fixtures also exercise compressed blocks.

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
