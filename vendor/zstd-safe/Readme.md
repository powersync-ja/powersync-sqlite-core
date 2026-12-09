# zstd-safe

This is a thin, no-std, safe abstraction built on top of the bindings from [zstd-sys].

It is close to a 1-for-1 mapping to the C functions, but uses rust types like slices instead of pointers and lengths.

For a more comfortable higher-level library (with `Read`/`Write` implementations), see [zstd-rs].

[zstd-rs]: https://github.com/gyscos/zstd-rs/tree/main/zstd-safe/zstd-sys
[zstd-rs]: https://github.com/gyscos/zstd-rs

## Local patch

Vendored from the crates.io release of zstd-safe 7.4.2 (BSD-3-Clause).
The `build.rs` patch does not force the `std` feature for
`wasm32`. PowerSync builds with `-Z build-std=panic_abort,core,alloc` and supplies
its own allocator and panic handler. Its zstd-sys dependency enables the local
`decompression-only` feature and the upstream `thin` size optimizations.
All wrapper code is unchanged.
