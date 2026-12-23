use std::time::Duration;

use tutti_ipc_exchange::{Layout, Requester, Responder};
use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessHandleCount};

const EXCHANGES: usize = 200;

/// The system opens and closes handles of its own; one per exchange too many would be 200.
const SLACK: usize = 50;

/// What each end keeps: the event it waits on twice (for its waits and for its disconnect
/// handles), the event it sets, and a timer where the system has high-resolution ones.
const PER_END: usize = 4;

fn open_count() -> usize {
    let mut count = 0;
    // SAFETY: the pseudo handle of this process and a writable count.
    let ok = unsafe { GetProcessHandleCount(GetCurrentProcess(), &mut count) };
    assert_ne!(ok, 0);
    count as usize
}

/// Neither end keeps the section, nor a handle for the other end.
pub(super) fn main() {
    let guard = Duration::from_secs(60);
    let layout = Layout::new(16, 16, 2).unwrap();
    let baseline = open_count();
    let mut pairs: Vec<_> = (0..EXCHANGES)
        .map(|_| {
            let (requester, peer) = Requester::create(layout).unwrap();
            let responder = Responder::open_owned(peer.into(), layout).unwrap();
            (requester, responder)
        })
        .collect();
    let kept = open_count() - baseline;
    let expected = 2 * PER_END * EXCHANGES;
    assert!(
        kept.abs_diff(expected) <= SLACK,
        "{kept} handles for {EXCHANGES} exchanges, expected {expected}"
    );
    let mut buf = [0; 16];
    for (requester, responder) in &mut pairs {
        let seq = requester.send(&[1]).unwrap();
        let request = responder.recv_timeout(guard, &mut buf).unwrap();
        responder.reply(request.seq, &[2]).unwrap();
        assert_eq!(requester.recv_timeout(seq, guard, &mut buf), Ok(1));
    }
    drop(pairs);
    assert!(open_count() <= baseline + SLACK);
    println!("test exchanges_keep_only_their_events_open ... ok");
}
