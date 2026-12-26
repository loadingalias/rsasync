//! Sets `socket_io` for each target whose kernel declarations the crate has, and `linux_kernel` for
//! those of Linux and Android: one kernel and its system calls, with glibc, musl, or Bionic.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rustc-check-cfg=cfg(socket_io)");
    let [os, arch] = ["CARGO_CFG_TARGET_OS", "CARGO_CFG_TARGET_ARCH"]
        .map(|name| std::env::var(name).expect("Cargo supplies the target"));
    if !matches!(arch.as_str(), "x86_64" | "aarch64") {
        return;
    }
    if matches!(os.as_str(), "linux" | "android") {
        println!("cargo::rustc-cfg=linux_kernel");
    }
    if matches!(os.as_str(), "linux" | "android" | "macos" | "ios" | "windows") {
        println!("cargo::rustc-cfg=socket_io");
    }
}
