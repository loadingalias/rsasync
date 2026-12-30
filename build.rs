//! Select the kernel and the I/O surfaces that the target and the requested features share.
//! Linux and Android share the Linux kernel. iOS uses kqueue without runtime workers.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(io_driver, xdp_io, local_io, movable_io, adapter_io, replay_io)");
    let [os, arch] = ["CARGO_CFG_TARGET_OS", "CARGO_CFG_TARGET_ARCH"]
        .map(|name| std::env::var(name).expect("Cargo supplies the target"));
    let common = matches!(arch.as_str(), "x86_64" | "aarch64");
    // `src/kernel.rs` has the numbers of these processors.
    let linux = matches!(os.as_str(), "linux" | "android")
        && (common || matches!(arch.as_str(), "riscv64" | "powerpc64" | "s390x"));
    if linux {
        println!("cargo::rustc-cfg=linux_kernel");
    }
    if !cfg!(feature = "driver") || !(linux || common && matches!(os.as_str(), "macos" | "ios" | "windows")) {
        return;
    }
    println!("cargo::rustc-cfg=io_driver");
    if cfg!(feature = "xdp") && os == "linux" {
        println!("cargo::rustc-cfg=xdp_io");
    }
    if os != "ios" && cfg!(feature = "local") {
        println!("cargo::rustc-cfg=local_io");
        if cfg!(feature = "movable") {
            println!("cargo::rustc-cfg=movable_io");
        }
        if cfg!(any(feature = "futures-io", feature = "tokio-io")) {
            println!("cargo::rustc-cfg=adapter_io");
        }
        // Loom replaces the threads that a replay orders.
        if cfg!(feature = "replay")
            && matches!(os.as_str(), "linux" | "macos")
            && std::env::var_os("CARGO_CFG_LOOM").is_none()
        {
            println!("cargo::rustc-cfg=replay_io");
        }
    }
}
