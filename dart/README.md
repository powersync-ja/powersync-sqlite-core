# Dart Tests

This folder contains tests written in Dart, as a convenient higher-level language.

The tests loads the compiled debug library. Before testing, build first using:

```sh
cargo build -p powersync_loadable
```

Then test here:

```sh
dart test
```

## End-to-end compression benchmark

Use a release extension for meaningful performance comparisons. From the
repository root, build it with `cargo build --release -p powersync_loadable`.
Then run this benchmark on its own from `dart/` so other tests do not contribute
to process CPU time:

```sh
POWERSYNC_BENCHMARK_LIBRARY=../target/release/libpowersync.so \
  dart test -j 1 test/sync_compression_benchmark_test.dart
```

It compares plaintext, Zstd, and dictionary-compressed versions of the same
records. Prebuilt BSON chunks pass through `powersync_control('line_binary', ...)`
to persist the oplog, followed by a checkpoint that applies the data to managed
physical tables (`direct: true`) with an index. Each run starts with a fresh
database, using 4096-byte pages and a 2 MiB page cache.

The default workload has 50,000 rows across 10 buckets, in chunks of 500 rows.
It runs two independent passes: CPU/wall timing on SQLite's native `memdb` VFS,
and I/O counting on the Dart tracking VFS with an in-memory backing filesystem
and DELETE journaling. The timing pass has no Dart VFS callbacks or tracking
overhead. These VFS implementations have different storage characteristics, so
the I/O counts describe the tracking pass, not native `memdb` operations.

Each pass warms up every encoding, rotates their order, and reports medians of
three runs. Override the workload without any extra tooling:

```sh
POWERSYNC_BENCHMARK_LIBRARY=../target/release/libpowersync.so \
  POWERSYNC_BENCHMARK_ROWS=100000 POWERSYNC_BENCHMARK_REPEATS=5 \
  dart test -j 1 test/sync_compression_benchmark_test.dart
```

Results include separate persistence, `sync_local`, and combined measurements:

- Process CPU time (user + system, all threads), measured with POSIX `clock()`
  or Windows `GetProcessTimes`, plus elapsed wall time, from native `memdb` runs.
- VFS read/write calls, bytes, and 4096-byte block touches, including repeated
  accesses and journal/temp files. An unaligned request may touch multiple blocks.
  These come from separate instrumented runs and are logical SQLite I/O requests,
  not physical disk I/O or a measurement of disk latency.

Persistence includes checkpoint decoding, dictionary receipt and lazy per-bucket
persistence, BSON chunk decoding, oplog/index writes, reference counts, bucket
state, and each chunk's transaction commit. Apply includes decompression, managed
table/index writes, and commit. Combined measurements sum the two phases.
Schema/connection setup, fixture loading, server-message serialization/compression,
validation, and reporting are excluded. The precomputed corpus and its compression
ratios are documented in `../crates/core/tests/fixtures/README.md`.

The example library path is for Linux; use `libpowersync.dylib` on macOS or
`powersync.dll` on Windows. The benchmark prints the actual library path used.
Without the override it follows the normal test library resolution (CI assets or
a local debug build), so ordinary test runs do not require a release build. The
Dart test runner remains JIT-compiled in either case.
