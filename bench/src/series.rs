// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! What happens in each second of a run: how much went through, how long it
//! took, and what the server and the load used for it, all on one clock.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::load::Shared;
use crate::record::{self, Latencies, Recorder, Tally, Window, merge};
use crate::server::{Container, Usage};

const SECOND: u64 = 1_000_000_000;

/// The state at the end of a second, and what came in during it.
#[derive(Debug)]
struct Look {
    /// The time on the clock of the run, in nanoseconds.
    at: u64,
    acked: Tally,
    read: Tally,
    server: Usage,
    load: Usage,
}

/// All of a run, second by second.
#[derive(Debug)]
pub struct Series {
    /// When the clock of the run started.
    pub began: jiff::Timestamp,
    looks: Vec<Look>,
}

/// What a stretch of time took.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Cost {
    /// CPUs' worth of time the server and the load used.
    pub server_cpus: f64,
    pub load_cpus: f64,
    /// The memory of the server at its end, and the page cache it had.
    pub memory_mib: u64,
    pub cache_mib: u64,
    pub written_bytes: u64,
}

/// One second as it is kept and drawn.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Second {
    /// Seconds since the load started, at its end.
    pub at: f64,
    /// Records per second.
    pub acked: f64,
    pub read: f64,
    /// In milliseconds. None where nothing came in.
    pub ack_p99: Option<f64>,
    pub read_p99: Option<f64>,
    pub server_cpus: f64,
    pub load_cpus: f64,
    pub memory_mib: f64,
    pub cache_mib: f64,
    /// MB per second.
    pub written: f64,
}

/// Looks once a second, on a thread of its own, until it is told to end.
pub struct Watch {
    over: Arc<AtomicBool>,
    looking: JoinHandle<Series>,
}

impl Watch {
    /// The clock of `shared` has to be running.
    pub fn start(
        shared: &Arc<Shared>,
        acks: &[Arc<Recorder>],
        reads: &[Arc<Recorder>],
        container: Container,
    ) -> Self {
        let over = Arc::new(AtomicBool::new(false));
        let (told, shared) = (Arc::clone(&over), Arc::clone(shared));
        let (acks, reads) = (acks.to_vec(), reads.to_vec());
        let began = jiff::Timestamp::now() - Duration::from_nanos(shared.now());
        let looking = thread::spawn(move || {
            let look = || {
                let recent = |of: &[Arc<Recorder>]| record::recent(of.iter().map(|r| &**r));
                Look {
                    at: shared.now(),
                    acked: recent(&acks),
                    read: recent(&reads),
                    server: container.usage(),
                    load: Usage::of_processes(&["self".to_owned()]),
                }
            };
            let mut looks = vec![look()];
            while !told.load(Ordering::Relaxed) {
                let next = looks.len() as u64 * SECOND;
                thread::sleep(Duration::from_nanos(next.saturating_sub(shared.now())));
                looks.push(look());
            }
            Series { began, looks }
        });
        Self { over, looking }
    }

    /// Everything until now, with the second that is not over yet.
    pub async fn end(self) -> Result<Series, String> {
        self.over.store(true, Ordering::Relaxed);
        let joined = tokio::task::spawn_blocking(|| self.looking.join().ok()).await;
        joined
            .ok()
            .flatten()
            .ok_or_else(|| "the watch panicked".into())
    }
}

impl Series {
    /// The look closest to `at`.
    fn nearest(&self, at: u64) -> Option<&Look> {
        self.looks.iter().min_by_key(|look| look.at.abs_diff(at))
    }

    pub fn cost(&self, window: Window) -> Cost {
        let ends = (self.nearest(window.from), self.nearest(window.to));
        let (Some(from), Some(to)) = ends else {
            return Cost::default();
        };
        let ms = to.at.saturating_sub(from.at).max(1) as f64 / 1e6;
        let cpus = |from: Usage, to: Usage| to.cpu_ms.saturating_sub(from.cpu_ms) as f64 / ms;
        Cost {
            server_cpus: cpus(from.server, to.server),
            load_cpus: cpus(from.load, to.load),
            memory_mib: to.server.memory_kib / 1024,
            cache_mib: to.server.cache_kib / 1024,
            written_bytes: since(from.server.written_bytes, to.server.written_bytes),
        }
    }

    /// How long what was acknowledged between two times took.
    pub fn acks_between(&self, from: u64, to: u64) -> Latencies {
        let mut sum = Tally::new();
        for look in &self.looks {
            if from < look.at && look.at <= to {
                merge(&mut sum, &look.acked);
            }
        }
        sum.latencies
    }

    pub fn seconds(&self) -> Vec<Second> {
        let pairs = self.looks.iter().zip(self.looks.iter().skip(1));
        let seconds = pairs.map(|(before, look)| {
            let took = look.at.saturating_sub(before.at).max(1) as f64 / SECOND as f64;
            let p99 = |tally: &Tally| {
                let p99 = tally.latencies.value_at_quantile(0.99) as f64 / 1e6;
                (tally.records > 0).then_some(p99)
            };
            let cpus = |of: fn(&Look) -> u64| since(of(before), of(look)) as f64 / 1e3 / took;
            Second {
                at: look.at as f64 / SECOND as f64,
                acked: look.acked.records as f64 / took,
                read: look.read.records as f64 / took,
                ack_p99: p99(&look.acked),
                read_p99: p99(&look.read),
                server_cpus: cpus(|look| look.server.cpu_ms),
                load_cpus: cpus(|look| look.load.cpu_ms),
                memory_mib: look.server.memory_kib as f64 / 1024.0,
                cache_mib: look.server.cache_kib as f64 / 1024.0,
                written: cpus(|look| look.server.written_bytes) / 1e3,
            }
        });
        seconds.collect()
    }
}

/// How much a counter grew. A server that was started again counts from
/// nothing.
fn since(before: u64, now: u64) -> u64 {
    if now < before { now } else { now - before }
}

const HEAD: &str = "utc,second,acked_per_s,read_per_s,ack_p99_ms,read_p99_ms,server_cpus,load_cpus,memory_mib,page_cache_mib,written_mb_per_s";

/// The seconds as CSV, with the time of day.
pub fn csv(began: jiff::Timestamp, seconds: &[Second]) -> String {
    let mut out = format!("{HEAD}\n");
    for second in seconds {
        let utc = began + Duration::from_secs_f64(second.at);
        let latency = |ms: Option<f64>| ms.map_or(String::new(), |ms| format!("{ms:.3}"));
        let _ = writeln!(
            out,
            "{},{:.3},{:.0},{:.0},{},{},{:.3},{:.3},{:.1},{:.1},{:.2}",
            utc.strftime("%Y-%m-%dT%H:%M:%S%.3fZ"),
            second.at,
            second.acked,
            second.read,
            latency(second.ack_p99),
            latency(second.read_p99),
            second.server_cpus,
            second.load_cpus,
            second.memory_mib,
            second.cache_mib,
            second.written,
        );
    }
    out
}

/// Reads what [`csv`] wrote.
pub fn read_csv(text: &str) -> Result<Vec<Second>, String> {
    let mut lines = text.lines();
    if lines.next() != Some(HEAD) {
        return Err("it is not a list of seconds".to_owned());
    }
    let seconds = lines.map(|line| {
        let mut fields = line.split(',').skip(1);
        let mut next = || {
            let field = fields.next().ok_or("a line is too short")?;
            if field.is_empty() {
                return Ok(None);
            }
            field.parse::<f64>().map(Some).map_err(|e| e.to_string())
        };
        Ok(Second {
            at: next()?.unwrap_or_default(),
            acked: next()?.unwrap_or_default(),
            read: next()?.unwrap_or_default(),
            ack_p99: next()?,
            read_p99: next()?,
            server_cpus: next()?.unwrap_or_default(),
            load_cpus: next()?.unwrap_or_default(),
            memory_mib: next()?.unwrap_or_default(),
            cache_mib: next()?.unwrap_or_default(),
            written: next()?.unwrap_or_default(),
        })
    });
    seconds.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn look(at: u64, records: u64, cpu_ms: u64) -> Look {
        let mut acked = Tally::new();
        acked.records = records;
        acked.latencies.saturating_record_n(2_000_000, records);
        let usage = Usage {
            cpu_ms,
            written_bytes: cpu_ms * 1_000_000,
            memory_kib: 2048,
            cache_kib: 1024,
        };
        Look {
            at: at * SECOND,
            acked,
            read: Tally::new(),
            server: usage,
            load: usage,
        }
    }

    fn series() -> Series {
        Series {
            began: "2026-12-31T10:00:00Z".parse().unwrap(),
            // Two seconds between the last two, and a restart in the middle.
            looks: vec![
                look(0, 0, 0),
                look(1, 100, 500),
                look(2, 50, 100),
                look(4, 60, 2100),
            ],
        }
    }

    #[test]
    fn each_second_has_what_happened_in_it() {
        let seconds = series().seconds();
        assert_eq!(seconds.len(), 3);
        assert_eq!((seconds[0].acked, seconds[0].server_cpus), (100.0, 0.5));
        assert_eq!(seconds[1].server_cpus, 0.1, "started again");
        assert_eq!((seconds[2].acked, seconds[2].server_cpus), (30.0, 1.0));
        assert_eq!((seconds[2].memory_mib, seconds[2].cache_mib), (2.0, 1.0));
        assert!((seconds[0].ack_p99.unwrap() - 2.0).abs() < 0.01);
        assert_eq!(seconds[0].read_p99, None, "nothing was read");
    }

    #[test]
    fn a_window_costs_what_was_used_in_it() {
        let window = Window {
            from: 2 * SECOND,
            to: 4 * SECOND,
        };
        let cost = series().cost(window);
        assert_eq!((cost.server_cpus, cost.memory_mib), (1.0, 2));
        assert_eq!(cost.written_bytes, 2_000_000_000);
        let acks = series().acks_between(0, 2 * SECOND);
        assert_eq!(acks.len(), 150);
    }

    #[test]
    fn what_is_written_is_read_again() {
        let series = series();
        let text = csv(series.began, &series.seconds());
        assert!(
            text.contains("\n2026-12-31T10:00:01.000Z,1.000,100,0,2.0"),
            "{text}"
        );
        let read = read_csv(&text).unwrap();
        assert_eq!(read.len(), 3);
        assert_eq!(
            (read[2].at, read[2].acked, read[2].read_p99),
            (4.0, 30.0, None)
        );
        assert!(read_csv("a,b\n").is_err());
    }
}
