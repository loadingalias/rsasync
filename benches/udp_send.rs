//! Compare one UDP send through buffer release. Run only in a private network namespace.
//! Give the dummy device 192.0.2.1/30, MTU 65535 and a permanent neighbor for 192.0.2.2.
//! Check the device packet count separately. This path measures no physical network or receiver.

#[expect(
    clippy::print_stdout,
    reason = "an ordinary bench run must explain the isolation requirement"
)]
fn main() -> Result<(), Box<dyn core::error::Error>> {
    if !std::env::args_os().any(|arg| arg == "--isolated") {
        println!("Skipped udp_send. Use --isolated inside a private Linux network namespace.");
        return Ok(());
    }
    #[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
    return measure::run();
    #[cfg(not(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64"))))]
    Err("the UDP send comparison requires Linux on x64 or ARM64".into())
}

#[cfg(all(target_os = "linux", any(target_arch = "x86_64", target_arch = "aarch64")))]
mod measure {
    use core::alloc::Layout;
    use core::net::SocketAddr;
    use core::num::{NonZeroU32, NonZeroU64};
    use std::time::Instant;

    use rsasync::buffer::{Lease, Pool, WriteLoan};
    use rsasync::capacity::Budget;
    use rsasync::driver::{Backend, Config, Datagram, Feature, FilePool, SendUsage, UdpOptions};
    use rsasync::local::{UdpSocket, file};
    use rsasync::runtime::Runtime;

    type Result<T> = core::result::Result<T, Box<dyn core::error::Error>>;

    const SLOT: usize = 65_536;
    const SLOTS: u32 = 16;
    const WARM: u32 = 256;
    const SENDS: u32 = 2048;

    #[derive(Debug, Clone, Copy)]
    enum Mode {
        Ordinary,
        Plain,
        Registered,
    }

    fn leases(mut pool: Pool) -> Result<Vec<Lease>> {
        let contents = vec![0x5a; SLOT];
        (0..SLOTS)
            .map(|_| {
                let mut loan = WriteLoan::new(pool.acquire()?);
                assert_eq!(loan.fill_from(&contents), SLOT);
                Ok(Lease::from(loan.into_inner()))
            })
            .collect()
    }

    async fn sample(
        socket: &mut UdpSocket,
        pages: &[Lease],
        mode: Mode,
        size: usize,
        count: u32,
    ) -> Result<(u128, u32)> {
        let peer = SocketAddr::from(([192, 0, 2, 2], 9000));
        let mut copies = 0;
        let start = Instant::now();
        for page in pages.iter().cycle().take(count as usize) {
            let packet = Datagram::new(page.view(..size).ok_or("payload exceeds slot")?, peer);
            match mode {
                Mode::Ordinary => assert_eq!(socket.send_to(packet)?.await?.0?, 1),
                Mode::Plain | Mode::Registered => {
                    let (sent, release) = socket.send_to_zero_copy(packet)?;
                    assert_eq!(sent.await??, 1);
                    match release.await?.0 {
                        SendUsage::ZeroCopy => {}
                        SendUsage::Copied => copies += 1,
                        SendUsage::NoNotice => return Err("missing copy report".into()),
                    }
                }
            }
        }
        Ok((start.elapsed().as_nanos(), copies))
    }

    #[expect(clippy::print_stdout, reason = "the measurement reports every sample after the run")]
    pub(super) fn run() -> Result<()> {
        use Mode::{Ordinary as O, Plain as P, Registered as R};

        let config = Config::new().backend(Backend::IoUring).require(Feature::ZeroCopySend);
        let runtime = Runtime::builder()
            .driver(config)
            .build()
            .expect("the host supports io_uring");
        runtime
            .block_on(async {
                let mut socket = UdpSocket::bind(([192, 0, 2, 1], 0).into(), UdpOptions::default())?.await??;
                let budget = Budget::new(NonZeroU64::new(4 << 20).expect("nonzero pool budget"));
                let layout = Layout::from_size_align(SLOT, 4096)?;
                let pool = || FilePool::new(&budget, NonZeroU32::new(SLOTS).expect("nonzero slots"), layout);
                let plain = leases(pool()?.into_plain())?;
                let registered = leases(file::register_pool(pool()?)?)?;
                let pages = |mode| match mode {
                    P => &plain,
                    O | R => &registered,
                };
                let mut rows = Vec::new();
                for size in [1200, 4096, 8192, 16_384, 32_768, 61_440] {
                    for mode in [O, P, R] {
                        sample(&mut socket, pages(mode), mode, size, WARM).await?;
                    }
                    for order in [[O, P, R], [R, P, O], [P, R, O], [O, R, P], [R, O, P], [P, O, R]] {
                        for mode in order {
                            let (ns, copies) = sample(&mut socket, pages(mode), mode, size, SENDS).await?;
                            rows.push((size, mode, ns, copies));
                        }
                    }
                }
                socket.close()?.await?;
                file::unregister_pool()?;
                drop((plain, registered));
                assert_eq!(budget.available(), budget.bound());
                for (bytes, mode, ns, copies) in rows {
                    println!("udp_send {bytes} {mode:?} {SENDS} {ns} {copies}");
                }
                Ok(())
            })
            .expect("the measurement ran on the local owner")
    }
}
