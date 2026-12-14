//! Sets `linux_kernel` for Linux and Android: one kernel and its system calls, with glibc, musl, or
//! Bionic.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    if matches!(std::env::var("CARGO_CFG_TARGET_OS").as_deref(), Ok("linux" | "android")) {
        println!("cargo::rustc-cfg=linux_kernel");
    }
}
