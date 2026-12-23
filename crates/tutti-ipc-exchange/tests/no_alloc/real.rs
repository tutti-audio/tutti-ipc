use std::alloc::{GlobalAlloc, Layout as AllocLayout, System};
use std::cell::Cell;
use std::thread;
use std::time::Duration;

use tutti_ipc_exchange::{Layout, Requester, Responder, channel};

thread_local! {
    static ARMED: Cell<bool> = const { Cell::new(false) };
    static EVENTS: Cell<u64> = const { Cell::new(0) };
}

struct Counting;

fn note() {
    if ARMED.with(Cell::get) {
        EVENTS.with(|events| events.set(events.get() + 1));
    }
}

// SAFETY: every call is forwarded to `System` unchanged; the counter is a `Cell` in a const
// thread-local, which neither allocates nor needs a destructor.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: AllocLayout) -> *mut u8 {
        note();
        // SAFETY: the caller's contract for `alloc` is `System`'s.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: AllocLayout) {
        note();
        // SAFETY: the caller's contract for `dealloc` is `System`'s.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: AllocLayout, new_size: usize) -> *mut u8 {
        note();
        // SAFETY: the caller's contract for `realloc` is `System`'s.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Runs `body` on this thread and returns how many allocations and frees it made.
fn count<R>(body: impl FnOnce() -> R) -> (R, u64) {
    EVENTS.with(|events| events.set(0));
    ARMED.with(|armed| armed.set(true));
    let result = body();
    ARMED.with(|armed| armed.set(false));
    (result, EVENTS.with(Cell::get))
}

const GUARD: Duration = Duration::from_secs(60);
const ROUNDS: u32 = 2_000;

/// Ends the test binary if a wait with no deadline never does: a hang guard, never a measure.
fn hang_guard() {
    thread::spawn(|| {
        thread::sleep(Duration::from_secs(600));
        eprintln!("hang guard: no test takes 600 s");
        std::process::exit(2);
    });
}

/// The two ends made each way there is, the child's end opened here from owned handles.
fn pairs(layout: Layout) -> [(Requester, Responder); 3] {
    let requester = Requester::create(layout).unwrap();
    let handles = requester.try_clone_to_owned().unwrap();
    let parent_asks = (requester, Responder::open_owned(handles, layout).unwrap());
    let responder = Responder::create(layout).unwrap();
    let handles = responder.try_clone_to_owned().unwrap();
    let child_asks = (Requester::open_owned(handles, layout).unwrap(), responder);
    [channel(layout).unwrap(), parent_asks, child_asks]
}

#[test]
fn neither_end_allocates_while_sending_waiting_taking_and_replying() {
    hang_guard();
    for (mut requester, mut responder) in pairs(Layout::new(32, 32, 8).unwrap()) {
        let server = thread::spawn(move || {
            let mut buf = [0; 32];
            // Take the first request before arming: a thread's first use of its own runtime
            // state is not the exchange's.
            let first = responder.recv_timeout(GUARD, &mut buf).unwrap();
            responder.reply(first.seq, &buf[..first.len]).unwrap();
            let (_, events) = count(|| {
                for _ in 1..ROUNDS {
                    let request = responder.recv(&mut buf).unwrap();
                    responder.reply(request.seq, &buf[..request.len]).unwrap();
                }
            });
            events
        });
        let mut reply = [0; 32];
        let seq = requester.send(&[0; 32]).unwrap();
        requester.recv_timeout(seq, GUARD, &mut reply).unwrap();
        let (_, events) = count(|| {
            for i in 1..ROUNDS {
                let seq = requester.send(&[i as u8; 32]).unwrap();
                let n = requester.recv(seq, &mut reply).unwrap();
                assert_eq!(n, 32);
            }
        });
        assert_eq!(events, 0, "the requester's calls allocated or freed");
        assert_eq!(
            server.join().unwrap(),
            0,
            "the responder's calls allocated or freed"
        );
    }
}

#[test]
fn a_wait_that_times_out_and_a_poll_do_not_allocate() {
    for (mut requester, mut responder) in pairs(Layout::new(8, 8, 8).unwrap()) {
        let seq = requester.send(&[1]).unwrap();
        let mut buf = [0; 8];
        let (_, events) = count(|| {
            let _ = requester.try_recv(seq, &mut buf);
            let _ = requester.recv_timeout(seq, Duration::from_millis(1), &mut buf);
            let _ = responder.try_recv(&mut buf);
            let _ = responder.recv_timeout(Duration::from_millis(1), &mut buf);
        });
        assert_eq!(events, 0);
    }
}

#[test]
fn disconnecting_and_restarting_do_not_allocate() {
    hang_guard();
    for (mut requester, mut responder) in pairs(Layout::new(8, 8, 2).unwrap()) {
        let seq = requester.send(&[1]).unwrap();
        let mut buf = [0; 8];
        let (_, events) = count(|| {
            let handle = requester.disconnect_handle();
            handle.clone().disconnect();
            let _ = requester.recv(seq, &mut buf);
            let _ = requester.send(&[2]);
            requester.restart();
            let _ = requester.send(&[3]);
            let handle = responder.disconnect_handle();
            handle.clone().disconnect();
            let _ = responder.recv(&mut buf);
        });
        assert_eq!(events, 0);
    }
}

#[test]
fn the_counter_sees_an_allocation() {
    let (_, events) = count(|| std::hint::black_box(Box::new(7u64)));
    assert!(events >= 1, "a Box is an allocation and a free");
}
