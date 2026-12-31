// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What became of the settlements of messages that came together.
//!
//! Mostly nobody awaits them, so each message has one byte here, and what a
//! wait needs is made by whoever begins to wait.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

use super::desk::Fate;
use crate::{Error, lock};

const OPEN: u8 = 0;
const COUNTED: u8 = 1;
const LOST: u8 = 2;
const UNSURE: u8 = 3;
const ENDED: u8 = 4;

/// The settlements of the messages of one push, by their place in it.
#[derive(Debug)]
pub(super) struct Fates {
    each: Box<[AtomicU8]>,
    /// Whether anybody ever waited.
    watched: AtomicBool,
    waiting: Mutex<Vec<(usize, Waker)>>,
    /// Why the partition is not served any more.
    end: OnceLock<Error>,
}

impl Fates {
    pub(super) fn new(messages: usize) -> Self {
        Self {
            each: (0..messages).map(|_| AtomicU8::new(OPEN)).collect(),
            watched: AtomicBool::new(false),
            waiting: Mutex::default(),
            end: OnceLock::new(),
        }
    }

    /// Notes what became of the settlement at `place`. The first word
    /// counts.
    pub(super) fn tell(&self, place: usize, fate: Fate) {
        self.note(
            place,
            match fate {
                Fate::Counted => COUNTED,
                Fate::Lost { unsure: false } => LOST,
                Fate::Lost { unsure: true } => UNSURE,
            },
        );
    }

    /// Notes that nobody will know.
    pub(super) fn end(&self, place: usize, error: &Error) {
        if self.known(place).is_none() {
            self.end.get_or_init(|| error.clone());
            self.note(place, ENDED);
        }
    }

    fn note(&self, place: usize, fate: u8) {
        let Some(each) = self.each.get(place) else {
            return;
        };
        // In one order with `watched`: either this sees that somebody waits,
        // or they see the fate.
        let first = each.compare_exchange(OPEN, fate, Ordering::SeqCst, Ordering::SeqCst);
        if first.is_ok() && self.watched.load(Ordering::SeqCst) {
            let mut waiting = lock(&self.waiting);
            let woken: Vec<_> = waiting.extract_if(.., |(at, _)| *at == place).collect();
            drop(waiting);
            for (_, waker) in woken {
                waker.wake();
            }
        }
    }

    /// What became of the settlement at `place`, once that is known.
    pub(super) fn poll(&self, place: usize, cx: &Context<'_>) -> Poll<Result<Fate, Error>> {
        if let Some(known) = self.known(place) {
            return Poll::Ready(known);
        }
        self.watched.store(true, Ordering::SeqCst);
        let mut waiting = lock(&self.waiting);
        match waiting.iter_mut().find(|(at, _)| *at == place) {
            Some((_, waker)) => waker.clone_from(cx.waker()),
            None => waiting.push((place, cx.waker().clone())),
        }
        drop(waiting);
        self.known(place).map_or(Poll::Pending, Poll::Ready)
    }

    fn known(&self, place: usize) -> Option<Result<Fate, Error>> {
        let ended = || Err(self.end.get().cloned().unwrap_or(Error::Closed));
        let each = self
            .each
            .get(place)
            .map_or(ENDED, |each| each.load(Ordering::SeqCst));
        Some(match each {
            OPEN => return None,
            COUNTED => Ok(Fate::Counted),
            LOST => Ok(Fate::Lost { unsure: false }),
            UNSURE => Ok(Fate::Lost { unsure: true }),
            _ => ended(),
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "a test fails by panicking")]
mod tests {
    use std::future::poll_fn;
    use std::sync::Arc;

    use super::*;

    async fn fate(fates: &Fates, place: usize) -> Result<Fate, Error> {
        poll_fn(|cx| fates.poll(place, cx)).await
    }

    #[tokio::test]
    async fn each_settlement_has_its_fate() {
        let fates = Fates::new(4);
        fates.tell(0, Fate::Counted);
        fates.tell(0, Fate::Lost { unsure: true });
        fates.tell(1, Fate::Lost { unsure: false });
        fates.tell(2, Fate::Lost { unsure: true });
        let gone = |reason: &str| Error::InvalidMessage(reason.to_owned());
        fates.end(3, &gone("first"));
        fates.end(1, &gone("second"));
        assert_eq!(fate(&fates, 0).await.unwrap(), Fate::Counted);
        assert_eq!(fate(&fates, 1).await.unwrap(), Fate::Lost { unsure: false });
        assert_eq!(fate(&fates, 2).await.unwrap(), Fate::Lost { unsure: true });
        let error = fate(&fates, 3).await.unwrap_err();
        assert_eq!(error.to_string(), gone("first").to_string());
        let none = Fates::new(0);
        assert!(matches!(fate(&none, 0).await, Err(Error::Closed)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn who_waits_is_woken() {
        const MESSAGES: usize = 200;
        for _ in 0..50 {
            let fates = Arc::new(Fates::new(MESSAGES));
            let waits: Vec<_> = (0..MESSAGES)
                .map(|place| {
                    let fates = Arc::clone(&fates);
                    tokio::spawn(async move { fate(&fates, place).await })
                })
                .collect();
            let told = Arc::clone(&fates);
            tokio::spawn(async move {
                for place in (0..MESSAGES).rev() {
                    told.tell(place, Fate::Counted);
                }
            });
            for wait in waits {
                assert_eq!(wait.await.unwrap().unwrap(), Fate::Counted);
            }
            assert!(lock(&fates.waiting).len() < MESSAGES);
        }
    }
}
