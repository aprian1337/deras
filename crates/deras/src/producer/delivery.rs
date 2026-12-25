// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What became of a record, for whoever published it.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deras_proto::Offset;

use super::metrics::Metrics;
use crate::{Error, lock};

/// Where a confirmed record is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Receipt {
    partition: u32,
    offset: Option<Offset>,
    append_time_ms: Option<i64>,
}

impl Receipt {
    /// The partition the record is in.
    #[must_use]
    pub const fn partition(&self) -> u32 {
        self.partition
    }

    /// The record's offset in the partition. `None` with `acks = none`,
    /// where the server does not say.
    #[must_use]
    pub const fn offset(&self) -> Option<Offset> {
        self.offset
    }

    /// When the server stored the record, if the stream's `timestamp_type`
    /// is `append`.
    #[must_use]
    pub fn append_time(&self) -> Option<SystemTime> {
        let ms = u64::try_from(self.append_time_ms?).ok()?;
        UNIX_EPOCH.checked_add(Duration::from_millis(ms))
    }
}

/// Records that were not confirmed and that nobody waits for: sent with
/// [`Producer::send`](crate::Producer::send), or their [`Delivery`] was
/// dropped.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct LostRecords {
    /// The partition they were for.
    pub partition: u32,
    /// How many.
    pub count: u32,
    /// Why.
    pub error: Error,
}

type OnError = Box<dyn Fn(&LostRecords) + Send + Sync>;

/// Where failures go that nobody waits for.
pub(crate) struct Reports {
    pub(crate) on_error: Option<OnError>,
    /// The first one since the last flush, for the next flush to return.
    pub(crate) unseen: Mutex<Option<Error>>,
    pub(crate) metrics: Metrics,
}

impl fmt::Debug for Reports {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reports").finish_non_exhaustive()
    }
}

impl Reports {
    fn lost(&self, lost: &LostRecords) {
        tracing::warn!(
            partition = lost.partition,
            records = lost.count,
            error = %lost.error,
            "records were not delivered"
        );
        lock(&self.unseen).get_or_insert_with(|| lost.error.clone());
        if let Some(on_error) = &self.on_error {
            on_error(lost);
        }
    }
}

/// Where the records of a batch were stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(crate) base_offset: Option<Offset>,
    pub(crate) append_time_ms: Option<i64>,
}

#[derive(Debug, Default)]
struct State {
    outcome: Option<Result<Stored, Error>>,
    waiting: Vec<Waker>,
    /// Records whose deliveries were dropped before the outcome.
    unwatched: u32,
}

/// The outcome of one batch, shared by its records.
#[derive(Debug)]
pub(crate) struct Fate {
    partition: u32,
    state: Mutex<State>,
    reports: Arc<Reports>,
}

impl Fate {
    pub(crate) fn new(partition: u32, reports: Arc<Reports>) -> Arc<Self> {
        Arc::new(Self {
            partition,
            state: Mutex::default(),
            reports,
        })
    }

    /// Settles the batch, once: later calls change nothing.
    pub(crate) fn settle(&self, outcome: Result<Stored, Error>) {
        let (waiting, unwatched, error) = {
            let mut state = lock(&self.state);
            if state.outcome.is_some() {
                return;
            }
            let error = outcome.as_ref().err().cloned();
            state.outcome = Some(outcome);
            (std::mem::take(&mut state.waiting), state.unwatched, error)
        };
        if let Some(error) = error.filter(|_| unwatched > 0) {
            self.reports.lost(&LostRecords {
                partition: self.partition,
                count: unwatched,
                error,
            });
        }
        for waker in waiting {
            waker.wake();
        }
    }

    pub(crate) fn is_settled(&self) -> bool {
        lock(&self.state).outcome.is_some()
    }

    /// The record `index` of this batch, to wait for.
    pub(crate) fn delivery(self: &Arc<Self>, index: u32) -> Delivery {
        Delivery {
            fate: Arc::clone(self),
            index,
            waker: None,
            seen: false,
        }
    }

    /// Waits for the batch, whatever becomes of it.
    pub(crate) async fn settled(self: Arc<Self>) {
        let mut delivery = self.delivery(0);
        // Watching is not publishing: dropping this reports nothing.
        delivery.seen = true;
        let _ = delivery.await;
    }
}

/// A record on its way. Awaiting it gives where the record was stored, or
/// why it was not.
///
/// The record is sent whether or not this is awaited. Dropped before the
/// record is confirmed, it leaves a failure to the producer's
/// [`on_error`](crate::ProducerBuilder::on_error) callback and to
/// [`flush`](crate::Producer::flush).
#[derive(Debug)]
#[must_use = "a delivery that is not awaited reports failures only through `on_error` and `flush`"]
pub struct Delivery {
    fate: Arc<Fate>,
    index: u32,
    /// This delivery's place among the batch's wakers.
    waker: Option<usize>,
    /// Whether the outcome was handed out.
    seen: bool,
}

impl Delivery {
    /// The partition the record goes to.
    #[must_use]
    pub fn partition(&self) -> u32 {
        self.fate.partition
    }
}

impl Future for Delivery {
    type Output = Result<Receipt, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut state = lock(&this.fate.state);
        let Some(outcome) = state.outcome.clone() else {
            if let Some(waker) = this.waker.and_then(|at| state.waiting.get_mut(at)) {
                waker.clone_from(cx.waker());
            } else {
                this.waker = Some(state.waiting.len());
                state.waiting.push(cx.waker().clone());
            }
            return Poll::Pending;
        };
        drop(state);
        this.seen = true;
        Poll::Ready(outcome.map(|stored| {
            Receipt {
                partition: this.fate.partition,
                offset: stored
                    .base_offset
                    .map(|base| Offset::new(base.get().saturating_add(this.index.into()))),
                append_time_ms: stored.append_time_ms,
            }
        }))
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        if self.seen {
            return;
        }
        let error = {
            let mut state = lock(&self.fate.state);
            match &state.outcome {
                None => {
                    state.unwatched += 1;
                    return;
                }
                Some(Ok(_)) => return,
                Some(Err(error)) => error.clone(),
            }
        };
        self.fate.reports.lost(&LostRecords {
            partition: self.fate.partition,
            count: 1,
            error,
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    fn fate(counted: &Arc<AtomicU32>) -> (Arc<Fate>, Arc<Reports>) {
        let counted = Arc::clone(counted);
        let reports = Arc::new(Reports {
            on_error: Some(Box::new(move |lost| {
                assert_eq!(lost.partition, 3);
                counted.fetch_add(lost.count, Ordering::Relaxed);
            })),
            unseen: Mutex::default(),
            metrics: Metrics::default(),
        });
        let fate = Fate::new(3, Arc::clone(&reports));
        assert!(format!("{fate:?}").contains("Reports"));
        (fate, reports)
    }

    #[tokio::test]
    async fn records_of_a_batch_get_offsets_in_order() {
        let lost = Arc::default();
        let (fate, _) = fate(&lost);
        let deliveries: Vec<_> = (0..3).map(|i| fate.delivery(i)).collect();
        let waiting = tokio::spawn(async move {
            let mut offsets = Vec::new();
            for delivery in deliveries {
                let receipt = delivery.await.unwrap();
                assert_eq!(receipt.partition(), 3);
                assert_eq!(
                    receipt.append_time(),
                    Some(UNIX_EPOCH + Duration::from_millis(5))
                );
                offsets.push(receipt.offset().unwrap().get());
            }
            offsets
        });
        tokio::task::yield_now().await;
        fate.settle(Ok(Stored {
            base_offset: Some(Offset::new(40)),
            append_time_ms: Some(5),
        }));
        fate.settle(Err(Error::Closed));
        assert_eq!(waiting.await.unwrap(), [40, 41, 42]);
        assert!(fate.is_settled());
        assert_eq!(lost.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_failure_nobody_waits_for_is_reported_once_per_record() {
        let lost = Arc::default();
        let (fate, reports) = fate(&lost);
        let watched = fate.delivery(0);
        let late = fate.delivery(1);
        drop(fate.delivery(2));
        drop(fate.delivery(3));
        let looking = tokio::spawn(Arc::clone(&fate).settled());
        tokio::task::yield_now().await;
        assert_eq!(lost.load(Ordering::Relaxed), 0);
        fate.settle(Err(Error::Closed));
        assert_eq!(lost.load(Ordering::Relaxed), 2);
        assert!(matches!(watched.await, Err(Error::Closed)));
        assert_eq!(lost.load(Ordering::Relaxed), 2, "its caller heard");
        drop(late);
        assert_eq!(lost.load(Ordering::Relaxed), 3);
        looking.await.unwrap();
        assert!(matches!(*lock(&reports.unseen), Some(Error::Closed)));
    }

    #[test]
    fn a_stored_record_nobody_waits_for_is_not_reported() {
        let lost = Arc::default();
        let (fate, reports) = fate(&lost);
        drop(fate.delivery(0));
        let late = fate.delivery(1);
        fate.settle(Ok(Stored {
            base_offset: None,
            append_time_ms: None,
        }));
        drop(late);
        assert_eq!(lost.load(Ordering::Relaxed), 0);
        assert!(lock(&reports.unseen).is_none());
    }
}
