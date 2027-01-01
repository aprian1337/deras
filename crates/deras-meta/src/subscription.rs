// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Subscriptions as the catalog holds them (ADR 0018): their names, modes,
//! filters and settings, and the [`GroupConfig`] those add up to.

use core::fmt;
use core::time::Duration;

use deras_core::members::Timeouts;
use deras_core::share::{GroupConfig, Mode, Retry};
use deras_core::subject::SubjectFilter;
use deras_proto::SubscriptionUid;

use crate::settings::{Explicit, Kind, Setting, flag, limit, whole};
use crate::{NameError, StreamName};

/// What a stream's dead-letter stream is called, after the stream's name.
pub const DEAD_LETTER_SUFFIX: &str = ".dlq";

/// Every setting of a subscription, by name.
pub const SUBSCRIPTION_SETTINGS: &[Setting] = &[
    Setting {
        name: "dead_letter",
        default: "true",
        expected: "`true` or `false`",
        description: "Copy a message that is rejected or out of deliveries to the stream \
                      `<stream>.dlq` before it is dropped. With `false` it is only dropped, and \
                      counted.",
    },
    Setting {
        name: "dead_letter_expired",
        default: "false",
        expected: "`true` or `false`",
        description: "Copy a message there too when its time to live ends before anyone handled \
                      it.",
    },
    Setting {
        name: "expire_after_ms",
        default: "604800000",
        expected: "a whole number of milliseconds from 1000 to 31536000000, or -1 to keep it",
        description: "Delete a consumer group that has had no member for this long, so that it \
                      holds no messages for nobody. Only for the mode `group`.",
    },
    Setting {
        name: "lock_max_ms",
        default: "43200000",
        expected: "a whole number of milliseconds from 1 to 86400000",
        description: "The longest lock a consumer can ask for.",
    },
    Setting {
        name: "lock_min_ms",
        default: "1000",
        expected: "a whole number of milliseconds from 1 to 86400000",
        description: "The shortest lock a consumer gets, whatever it asks for.",
    },
    Setting {
        name: "max_consumers",
        default: "-1",
        expected: "a whole number from 1 to 1000000, or -1 for no limit",
        description: "How many consumers can be attached to a partition at once, or how many \
                      members a consumer group can have.",
    },
    Setting {
        name: "max_deliveries",
        default: "10",
        expected: "a whole number from 1 to 1000000, or -1 for no limit",
        description: "How often a message is delivered before it goes to the dead-letter stream.",
    },
    Setting {
        name: "max_in_flight",
        default: "2000",
        expected: "a whole number from 1 to 100000",
        description: "How many messages of each partition are out with consumers at once.",
    },
    Setting {
        name: "max_in_flight_per_consumer",
        default: "1000",
        expected: "a whole number from 1 to 100000",
        description: "How many of them one consumer can have, whatever it asks for.",
    },
    Setting {
        name: "pause_at_failures",
        default: "-1",
        expected: "a whole number from 1 to 100, or -1 for no limit",
        description: "Hand nothing out for a minute once this many of a partition's last 100 \
                      deliveries failed, and then try 10 messages before going on. A delivery \
                      fails if the message is nacked or rejected, or its lock runs out.",
    },
    Setting {
        name: "paused",
        default: "false",
        expected: "`true` or `false`",
        description: "Hand nothing out for now. What is out can still be settled.",
    },
    Setting {
        name: "rebalance_timeout_ms",
        default: "60000",
        expected: "a whole number of milliseconds from 1 to 86400000",
        description: "How long a member of a consumer group can take to finish its work on a \
                      partition that moves to another. Only for the mode `group`.",
    },
    Setting {
        name: "retry",
        default: "exponential:1000:300000",
        expected: "`exponential:<first ms>:<longest ms>`, or `schedule:<ms>,<ms>,…` with 1 to 16 \
                   waits, each at most 7776000000 milliseconds",
        description: "How long a message waits after a failed delivery: twice as long after each, \
                      with jitter, or the waits listed, the last of which repeats.",
    },
    Setting {
        name: "session_timeout_ms",
        default: "30000",
        expected: "a whole number of milliseconds from 1 to 86400000",
        description: "How long a member of a consumer group can be silent before its partitions \
                      go to others. Only for the mode `group`.",
    },
];

/// The settings of a subscription.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OfSubscription;

/// A setting's value, typed.
enum Value {
    DeadLetter(bool),
    DeadLetterExpired(bool),
    ExpireAfter(Option<Duration>),
    LockMin(Duration),
    LockMax(Duration),
    MaxConsumers(u32),
    MaxDeliveries(u32),
    MaxInFlight(u32),
    MaxInFlightPerConsumer(u32),
    PauseAtFailures(u32),
    Paused(bool),
    RebalanceTimeout(Duration),
    Retry(Retry),
    SessionTimeout(Duration),
}

impl Kind for OfSubscription {
    const ALL: &'static [Setting] = SUBSCRIPTION_SETTINGS;
    const OF: &'static str = "subscription";

    fn canonical(name: &str, value: &str) -> Option<String> {
        // Every value is taken in only one spelling.
        parse(name, value).map(|_| value.to_owned())
    }
}

fn within(value: &str, max: u32) -> Option<u32> {
    whole(value).filter(|n| (1..=max).contains(n))
}

/// `-1` for no limit, which is 0 here, or a number up to a million.
fn up_to(value: &str) -> Option<u32> {
    limit(value)
        .and_then(|n| u32::try_from(n).ok())
        .filter(|&n| n <= 1_000_000)
}

fn lock(value: &str) -> Option<Duration> {
    within(value, 86_400_000).map(|ms| Duration::from_millis(ms.into()))
}

/// `-1` for ever, or from a second to a year.
fn expiry(value: &str) -> Option<Value> {
    if value == "-1" {
        return Some(Value::ExpireAfter(None));
    }
    let after = whole(value).filter(|ms| (1000..=31_536_000_000_u64).contains(ms))?;
    Some(Value::ExpireAfter(Some(Duration::from_millis(after))))
}

fn wait(value: &str) -> Option<Duration> {
    whole(value)
        .map(Duration::from_millis)
        .filter(|&wait| wait <= deras_core::share::MAX_DELAY)
}

fn retry(value: &str) -> Option<Retry> {
    if let Some(waits) = value.strip_prefix("schedule:") {
        let waits: Vec<Duration> = waits.split(',').map(wait).collect::<Option<_>>()?;
        return (waits.len() <= 16).then(|| Retry::Schedule(waits.into()));
    }
    let (min, max) = value.strip_prefix("exponential:")?.split_once(':')?;
    let (min, max) = (wait(min)?, wait(max)?);
    (!min.is_zero() && min <= max).then_some(Retry::Exponential { min, max })
}

/// A count of a hundred, or 0 for `-1`.
fn percent(value: &str) -> Option<u32> {
    up_to(value).filter(|&count| count <= 100)
}

fn parse(name: &str, value: &str) -> Option<Value> {
    Some(match name {
        "dead_letter" => Value::DeadLetter(flag(value)?),
        "dead_letter_expired" => Value::DeadLetterExpired(flag(value)?),
        "expire_after_ms" => expiry(value)?,
        "lock_max_ms" => Value::LockMax(lock(value)?),
        "lock_min_ms" => Value::LockMin(lock(value)?),
        "max_consumers" => Value::MaxConsumers(up_to(value)?),
        "max_deliveries" => Value::MaxDeliveries(up_to(value)?),
        "max_in_flight" => Value::MaxInFlight(within(value, 100_000)?),
        "max_in_flight_per_consumer" => Value::MaxInFlightPerConsumer(within(value, 100_000)?),
        "pause_at_failures" => Value::PauseAtFailures(percent(value)?),
        "paused" => Value::Paused(flag(value)?),
        "rebalance_timeout_ms" => Value::RebalanceTimeout(lock(value)?),
        "retry" => Value::Retry(retry(value)?),
        "session_timeout_ms" => Value::SessionTimeout(lock(value)?),
        _ => return None,
    })
}

/// The name of a subscription, unique on its stream, under the rules of
/// stream names.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionName(StreamName);

impl SubscriptionName {
    /// Checks `name` against the naming rules.
    ///
    /// # Errors
    ///
    /// The first rule `name` breaks.
    pub fn new(name: &str) -> Result<Self, NameError> {
        StreamName::new(name).map(Self)
    }

    /// The name as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for SubscriptionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Where a new subscription begins on each partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Start {
    /// With the oldest message the partition keeps.
    Earliest,
    /// With the next message published.
    #[default]
    Latest,
    /// With the first message from this time on, in milliseconds since the
    /// Unix epoch.
    Timestamp(i64),
}

/// A subscription as the catalog holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SubscriptionMeta {
    /// Its identity.
    pub uid: SubscriptionUid,
    /// Its name, unique on its stream.
    pub name: SubscriptionName,
    /// 1 at creation, one more for every change.
    pub epoch: u64,
    /// Who may get which message.
    pub mode: Mode,
    /// Only messages whose subject one of its patterns matches.
    pub filter: Option<SubjectFilter>,
    /// Where it begins.
    pub start: Start,
    /// The settings it sets itself.
    pub settings: Explicit<OfSubscription>,
}

impl SubscriptionMeta {
    /// What its groups work by.
    #[must_use]
    pub fn config(&self) -> GroupConfig {
        self.effective().0
    }

    /// How long a consumer group waits for its members.
    #[must_use]
    pub fn timeouts(&self) -> Timeouts {
        self.effective().1
    }

    fn effective(&self) -> (GroupConfig, Timeouts) {
        let (mut config, mut timeouts) = (GroupConfig::DEFAULT, Timeouts::DEFAULT);
        config.mode = self.mode;
        for (name, value, _) in self.settings.effective() {
            // Every value in effect is a default or was checked on the way in.
            let parsed = parse(name, value);
            debug_assert!(parsed.is_some(), "{name} = {value} was checked");
            match parsed {
                Some(Value::DeadLetter(on)) => config.dead_letter = on,
                Some(Value::DeadLetterExpired(on)) => config.dead_letter_expired = on,
                Some(Value::ExpireAfter(after)) => timeouts.expire_after = after,
                Some(Value::LockMin(lock)) => config.lock_min = lock,
                Some(Value::LockMax(lock)) => config.lock_max = lock,
                Some(Value::MaxConsumers(n)) => config.max_consumers = n,
                Some(Value::MaxDeliveries(n)) => config.max_deliveries = n,
                Some(Value::MaxInFlight(n)) => config.max_in_flight = n,
                Some(Value::MaxInFlightPerConsumer(n)) => config.max_in_flight_per_consumer = n,
                Some(Value::PauseAtFailures(n)) => config.pause_at_failures = n,
                Some(Value::Paused(on)) => config.paused = on,
                Some(Value::RebalanceTimeout(time)) => timeouts.rebalance = time,
                Some(Value::Retry(retry)) => config.retry = retry,
                Some(Value::SessionTimeout(time)) => timeouts.session = time,
                None => {}
            }
        }
        // The two are set apart, so the longest gives way.
        config.lock_max = config.lock_max.max(config.lock_min);
        // A consumer group gives up on no message.
        config.dead_letter &= self.mode != Mode::Group;
        (config, timeouts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with(settings: &[(&str, &str)]) -> GroupConfig {
        meta(settings).config()
    }

    fn meta(settings: &[(&str, &str)]) -> SubscriptionMeta {
        SubscriptionMeta {
            uid: SubscriptionUid::new(1),
            name: SubscriptionName::new("work").unwrap(),
            epoch: 1,
            mode: Mode::KeyShared,
            filter: None,
            start: Start::Latest,
            settings: Explicit::parse(settings.iter().copied()).unwrap(),
        }
    }

    #[test]
    fn the_defaults_are_those_of_the_engine() {
        let mut expected = GroupConfig::DEFAULT;
        expected.mode = Mode::KeyShared;
        assert_eq!(with(&[]), expected);
        assert!(SUBSCRIPTION_SETTINGS.is_sorted_by_key(|setting| setting.name));
    }

    #[test]
    fn each_setting_changes_its_own_part() {
        let config = with(&[
            ("dead_letter", "false"),
            ("dead_letter_expired", "true"),
            ("lock_max_ms", "5000"),
            ("lock_min_ms", "2"),
            ("max_consumers", "3"),
            ("max_deliveries", "-1"),
            ("max_in_flight", "7"),
            ("max_in_flight_per_consumer", "6"),
            ("pause_at_failures", "100"),
            ("paused", "true"),
            ("retry", "schedule:0,10,7776000000"),
        ]);
        let ms = Duration::from_millis;
        assert_eq!(
            (
                config.dead_letter,
                config.dead_letter_expired,
                config.paused
            ),
            (false, true, true)
        );
        assert_eq!((config.lock_min, config.lock_max), (ms(2), ms(5000)));
        assert_eq!((config.max_consumers, config.max_deliveries), (3, 0));
        assert_eq!(
            (config.max_in_flight, config.max_in_flight_per_consumer),
            (7, 6)
        );
        assert_eq!(config.pause_at_failures, 100);
        let waits = [ms(0), ms(10), deras_core::share::MAX_DELAY];
        assert_eq!(config.retry, Retry::Schedule(waits.into()));
        let above = with(&[("lock_min_ms", "50000"), ("lock_max_ms", "10")]);
        assert_eq!(above.lock_max, above.lock_min);
    }

    #[test]
    fn a_consumer_group_waits_as_long_as_it_is_set_to() {
        assert_eq!(meta(&[]).timeouts(), Timeouts::DEFAULT);
        let set = meta(&[
            ("expire_after_ms", "7000"),
            ("rebalance_timeout_ms", "3000"),
            ("session_timeout_ms", "2000"),
        ]);
        let expected = Timeouts {
            session: Duration::from_secs(2),
            rebalance: Duration::from_secs(3),
            expire_after: Some(Duration::from_secs(7)),
        };
        assert_eq!(set.timeouts(), expected);
    }

    #[test]
    fn values_out_of_range_are_refused() {
        for (name, value) in [
            ("dead_letter", "yes"),
            ("lock_min_ms", "0"),
            ("lock_max_ms", "86400001"),
            ("max_consumers", "0"),
            ("max_deliveries", "1000001"),
            ("max_in_flight", "100001"),
            ("max_in_flight_per_consumer", "-1"),
            ("pause_at_failures", "0"),
            ("pause_at_failures", "101"),
            ("retry", "exponential:0:10"),
            ("retry", "exponential:11:10"),
            ("retry", "exponential:10"),
            ("retry", "schedule:"),
            ("retry", "schedule:7776000001"),
            (
                "retry",
                "schedule:1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17",
            ),
            ("retry", "10"),
        ] {
            let refused = Explicit::<OfSubscription>::parse([(name, value)]);
            assert!(refused.is_err(), "{name} = {value}");
        }
        let error = Explicit::<OfSubscription>::parse([("retri", "x")]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "there is no subscription setting `retri`; did you mean `retry`?"
        );
    }
}
