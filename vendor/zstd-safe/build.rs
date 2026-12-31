fn main() {
    // Preserve upstream's Hermit workaround. On WASM, respect the caller's std feature choice:
    // powersync builds only core and alloc and provides its own allocator and panic handler.
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    if target_os == "hermit" {
        println!("cargo:rustc-cfg=feature=\"std\"");
    }
}
