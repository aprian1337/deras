// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! In-memory implementations of the I/O traits, with fault injection.
//!
//! They are deterministic and single-threaded: tests and the simulator use
//! them to run code that needs files or sockets without touching the real
//! ones, and to inject failures that are hard to produce on real hardware.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "in-memory operations complete at once; the traits are async for real drivers"
)]

mod fs;
mod net;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};

pub use fs::{FsFaults, FsStats, MemFile, MemFs};
pub use net::{MemListener, MemNetwork, MemStream};

/// Runs a future to completion on the current thread.
///
/// Meant for tests of code built on the in-memory implementations. A future
/// that waits on something nothing else will ever complete blocks forever.
pub fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    thread_local! {
        // One waker per thread, made on its first use: a blocked-on future
        // costs no allocation, so allocation counts measure the code under
        // test and not this executor.
        static WAKER: Waker = Waker::from(Arc::new(Unpark(thread::current())));
    }
    let waker = WAKER.with(Waker::clone);
    let mut cx = Context::from_waker(&waker);
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park();
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::task::Poll;

    use super::block_on;

    #[test]
    fn block_on_wakes_by_reference() {
        let mut polled = false;
        let value = block_on(poll_fn(|cx| {
            if polled {
                return Poll::Ready(1);
            }
            polled = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }));
        assert_eq!(value, 1);
    }

    #[test]
    fn block_on_wakes_by_value() {
        let mut polled = false;
        let value = block_on(poll_fn(|cx| {
            if polled {
                return Poll::Ready(2);
            }
            polled = true;
            // Waking a clone exercises `Wake::wake`, which takes the waker by value.
            let waker = cx.waker().clone();
            waker.wake();
            Poll::Pending
        }));
        assert_eq!(value, 2);
    }
}
