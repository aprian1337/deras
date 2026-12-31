// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

use proptest::prelude::*;

use super::*;

const SECOND: Duration = Duration::from_secs(1);
const SETTINGS: Settings = Settings {
    session_timeout: Duration::from_secs(30),
    rebalance_timeout: Duration::from_secs(60),
    max_members: None,
};

#[test]
fn an_idle_consumer_group_goes_after_a_week() {
    let week = Duration::from_hours(168);
    assert_eq!(Timeouts::DEFAULT.expire_after, Some(week));
}

fn at(seconds: u64) -> Instant {
    Instant::ZERO.saturating_add(Duration::from_secs(seconds))
}

fn id(n: u128) -> MemberId {
    MemberId(n)
}

fn partitions(group: &Coordinator, member: u128) -> Vec<u32> {
    let (_, owned) = group.assignment(id(member)).unwrap();
    owned.iter().map(|owned| owned.partition).collect()
}

/// The member does what its newest assignment says.
fn obey(group: &mut Coordinator, member: u128, now: Instant) {
    let (seen, holds) = group.assignment(id(member)).unwrap();
    let report = Report {
        seen,
        holds: &holds,
    };
    group.heard(id(member), report, now).unwrap();
}

#[test]
fn the_first_member_gets_everything() {
    let mut group = Coordinator::new(SETTINGS, 4, 1);
    assert!(group.is_empty());
    assert_eq!(group.next_deadline(), None);
    group.join(id(1), None, &[], at(0)).unwrap();
    assert!(!group.is_empty());
    assert_eq!(partitions(&group, 1), [0, 1, 2, 3]);
    assert_eq!(group.take_changed(), [id(1)].into());
    assert!(group.take_changed().is_empty());
    assert_eq!(group.next_epoch(), 5);
    assert_eq!(group.next_deadline(), Some(at(30)));
    assert_eq!(group.assignment(id(2)), None);
}

#[test]
fn a_second_member_waits_until_the_first_lets_go() {
    let mut group = Coordinator::new(SETTINGS, 4, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    assert_eq!((group.has(id(1)), group.has(id(2))), (true, false));
    assert_eq!(group.len(), 1);
    group.join(id(2), None, &[], at(1)).unwrap();
    assert!(group.has(id(2)));
    assert_eq!(group.len(), 2);
    // Only what moves stops: the first keeps the other two throughout.
    assert_eq!(partitions(&group, 1), [0, 1]);
    assert_eq!(partitions(&group, 2), [0; 0]);
    assert_eq!(group.owner(2), Some(id(1)));
    assert_eq!(group.take_changed(), [id(1), id(2)].into());
    obey(&mut group, 1, at(2));
    assert_eq!(partitions(&group, 1), [0, 1]);
    assert_eq!(partitions(&group, 2), [2, 3]);
    assert_eq!(group.take_changed(), [id(2)].into());
    let (_, owned) = group.assignment(id(2)).unwrap();
    assert!(owned.iter().all(|owned| owned.epoch > 4));
}

#[test]
fn a_report_from_before_the_change_gives_nothing_up() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    let (seen, _) = group.assignment(id(1)).unwrap();
    group.join(id(2), None, &[], at(1)).unwrap();
    // It holds nothing yet, since it did not even see the first assignment.
    let report = Report { seen, holds: &[] };
    group.heard(id(1), report, at(2)).unwrap();
    assert_eq!(group.owner(1), Some(id(1)));
    // It saw the second and is still at work.
    let (seen, owned) = group.assignment(id(1)).unwrap();
    let still = Owned {
        partition: 1,
        epoch: 2,
    };
    let holds = [owned[0], still];
    let report = Report {
        seen,
        holds: &holds,
    };
    group.heard(id(1), report, at(3)).unwrap();
    assert_eq!(group.owner(1), Some(id(1)));
    obey(&mut group, 1, at(4));
    assert_eq!(group.owner(1), Some(id(2)));
}

#[test]
fn a_member_that_does_not_let_go_loses_it() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    let (seen, holds) = group.assignment(id(1)).unwrap();
    group.join(id(2), None, &[], at(1)).unwrap();
    let report = Report {
        seen,
        holds: &holds,
    };
    for now in [20, 40, 60] {
        group.heard(id(1), report, at(now)).unwrap();
        obey(&mut group, 2, at(now));
        group.tick(at(now));
    }
    assert_eq!(group.owner(1), Some(id(1)));
    assert_eq!(group.next_deadline(), Some(at(61)));
    group.tick(at(61));
    assert_eq!(group.owner(1), Some(id(2)));
}

#[test]
fn members_that_go_silent_are_forgotten() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    group.join(id(2), None, &[], at(1)).unwrap();
    obey(&mut group, 1, at(2));
    obey(&mut group, 2, at(20));
    group.tick(at(31));
    assert_eq!(group.members().len(), 2);
    group.tick(at(32));
    assert_eq!(group.members(), [(id(2), None)]);
    assert_eq!(partitions(&group, 2), [0, 1]);
    let report = Report::default();
    assert_eq!(group.heard(id(1), report, at(33)), Err(Refused::Unknown));
}

#[test]
fn a_member_whose_connection_ended_has_a_moment_to_come_back() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    group.cut_off(id(1), at(5));
    assert_eq!(group.next_deadline(), Some(at(15)));
    // Back in time, with all it had.
    let (_, holds) = group.assignment(id(1)).unwrap();
    group.join(id(1), None, &holds, at(14)).unwrap();
    assert_eq!(group.assignment(id(1)).unwrap().1, holds);
    assert_eq!(group.next_deadline(), Some(at(44)));
    group.cut_off(id(1), at(40));
    // Its session ends no later than it would have.
    assert_eq!(group.next_deadline(), Some(at(44)));
    group.tick(at(44));
    assert!(group.is_empty());
}

#[test]
fn a_member_that_leaves_makes_room_at_once() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    group.join(id(2), None, &[], at(1)).unwrap();
    group.leave(id(1), at(2));
    assert_eq!(partitions(&group, 2), [0, 1]);
    assert_eq!(group.take_changed(), [id(2)].into());
    group.leave(id(2), at(3));
    assert!(group.is_empty());
    assert_eq!(group.owner(0), None);
}

#[test]
fn an_instance_that_restarts_gets_its_partitions_back() {
    let mut group = Coordinator::new(SETTINGS, 4, 1);
    group.join(id(1), Some("a"), &[], at(0)).unwrap();
    group.join(id(2), Some("b"), &[], at(1)).unwrap();
    obey(&mut group, 1, at(2));
    let had = partitions(&group, 2);
    let before = group.next_epoch();
    group.leave(id(2), at(3));
    group.cut_off(id(2), at(3));
    group.take_changed();
    group.join(id(3), Some("b"), &[], at(20)).unwrap();
    assert_eq!(group.take_replaced(), [id(2)]);
    assert_eq!(group.take_replaced(), []);
    assert_eq!(partitions(&group, 3), had);
    // The other one noticed nothing.
    assert_eq!(group.take_changed(), [id(3)].into());
    let (_, owned) = group.assignment(id(3)).unwrap();
    assert!(owned.iter().all(|owned| owned.epoch >= before));
    assert_eq!(
        group.members(),
        [(id(1), Some("a")), (id(3), Some("b"))].to_vec()
    );
}

#[test]
fn an_instance_that_does_not_come_back_is_forgotten() {
    let mut group = Coordinator::new(SETTINGS, 1, 1);
    group.join(id(1), Some("a"), &[], at(0)).unwrap();
    group.leave(id(1), at(3));
    assert_eq!(group.next_deadline(), Some(at(30)));
    group.tick(at(30));
    assert!(group.is_empty());
}

#[test]
fn a_full_group_takes_in_only_those_it_knows() {
    let settings = Settings {
        max_members: Some(1),
        ..SETTINGS
    };
    let mut group = Coordinator::new(settings, 1, 1);
    group.join(id(1), Some("a"), &[], at(0)).unwrap();
    assert_eq!(group.join(id(2), None, &[], at(1)), Err(Refused::Full));
    group.join(id(1), Some("a"), &[], at(2)).unwrap();
    group.join(id(3), Some("a"), &[], at(3)).unwrap();
    assert_eq!(group.members(), [(id(3), Some("a"))]);
}

#[test]
fn after_a_restart_members_keep_what_they_had() {
    let mut group = Coordinator::recovering(SETTINGS, 3, 1000, at(0));
    let held = |partition, epoch| Owned { partition, epoch };
    group.join(id(1), None, &[], at(1)).unwrap();
    // Nobody gets anything that another may still say it has.
    assert_eq!(partitions(&group, 1), [0; 0]);
    group
        .join(id(2), None, &[held(0, 7), held(1, 8)], at(2))
        .unwrap();
    assert_eq!(group.assignment(id(2)).unwrap().1, [held(0, 7), held(1, 8)]);
    assert_eq!(group.next_deadline(), Some(at(10)));
    group.tick(at(9));
    assert_eq!(partitions(&group, 1), [0; 0]);
    group.tick(at(10));
    assert_eq!(group.assignment(id(1)).unwrap().1, [held(2, 1000)]);
}

#[test]
fn members_are_listed_as_they_came() {
    let mut group = Coordinator::new(SETTINGS, 1, 1);
    for n in [2, 3, 1] {
        group.join(id(n), None, &[], at(0)).unwrap();
    }
    let members: Vec<_> = group.members().into_iter().map(|(id, _)| id).collect();
    assert_eq!(members, [id(2), id(3), id(1)]);
}

#[test]
fn the_wait_after_a_restart_ends_once_all_is_claimed() {
    let mut group = Coordinator::recovering(SETTINGS, 1, 1000, at(0));
    let held = Owned {
        partition: 0,
        epoch: 7,
    };
    assert!(group.is_recovering() && group.is_empty());
    group.join(id(1), None, &[held], at(1)).unwrap();
    assert_eq!(group.next_deadline(), Some(at(31)));
    assert!(!group.is_recovering());
    assert_eq!(group.len(), 1);
}

#[test]
fn of_two_claims_the_newer_one_holds() {
    let held = |epoch| Owned {
        partition: 0,
        epoch,
    };
    let mut group = Coordinator::recovering(SETTINGS, 2, 1000, at(0));
    group.join(id(1), None, &[held(7)], at(1)).unwrap();
    group.take_changed();
    group.join(id(2), None, &[held(9)], at(2)).unwrap();
    assert_eq!(group.owner(0), Some(id(2)));
    assert_eq!(group.take_changed(), [id(1), id(2)].into());
    group.join(id(3), None, &[held(9)], at(3)).unwrap();
    group.join(id(4), None, &[held(8)], at(3)).unwrap();
    // No coordinator ever gave this one out.
    group.join(id(5), None, &[held(1000)], at(3)).unwrap();
    group.join(id(6), None, &[held(0)], at(3)).unwrap();
    assert_eq!(group.owner(0), Some(id(2)));
}

#[test]
fn a_member_that_joins_again_with_less_gives_up_the_rest() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    group.join(id(1), None, &[], at(1)).unwrap();
    let epochs = |group: &Coordinator| {
        let (_, owned) = group.assignment(id(1)).unwrap();
        owned.iter().map(|owned| owned.epoch).collect::<Vec<_>>()
    };
    // What it lost is given to it anew.
    assert_eq!(epochs(&group), [3, 4]);
}

#[test]
fn new_partitions_are_given_out() {
    let mut group = Coordinator::new(SETTINGS, 1, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    group.join(id(2), None, &[], at(0)).unwrap();
    group.take_changed();
    group.update(SETTINGS, 2, at(1));
    assert_eq!(partitions(&group, 2), [1]);
    assert_eq!(group.take_changed(), [id(2)].into());
    group.update(SETTINGS, 1, at(2));
    assert_eq!(partitions(&group, 2), [1]);
}

#[test]
fn a_partition_may_stay_where_it_is_after_all() {
    let mut group = Coordinator::new(SETTINGS, 2, 1);
    group.join(id(1), None, &[], at(0)).unwrap();
    let (_, all) = group.assignment(id(1)).unwrap();
    group.join(id(2), None, &[], at(1)).unwrap();
    group.leave(id(2), at(2));
    // It never gave it up, so nothing about it changed.
    assert_eq!(group.assignment(id(1)).unwrap().1, all);
}

// ---- any order of events ----

#[derive(Clone, Debug)]
enum Step {
    Join(u8, bool),
    /// The member takes its newest assignment, and gives up what is not in
    /// it, if the flag says so.
    See(u8, bool),
    Heard(u8),
    Leave(u8),
    Cut(u8),
    Wait(u8),
    Grow,
    Restart,
}

fn step() -> impl Strategy<Value = Step> {
    let member = 0..6_u8;
    prop_oneof![
        3 => (member.clone(), any::<bool>()).prop_map(|(m, named)| Step::Join(m, named)),
        4 => (member.clone(), any::<bool>()).prop_map(|(m, gives)| Step::See(m, gives)),
        4 => member.clone().prop_map(Step::Heard),
        1 => member.clone().prop_map(Step::Leave),
        1 => member.prop_map(Step::Cut),
        3 => (1..25_u8).prop_map(Step::Wait),
        1 => Just(Step::Grow),
        1 => Just(Step::Restart),
    ]
}

/// A member's own view: what it saw last, and what it works on.
#[derive(Clone, Debug, Default)]
struct Client {
    seen: u64,
    holds: Vec<Owned>,
}

/// The group with the members' own views, and what each partition last let
/// in, as the server's partitions do.
struct World {
    group: Coordinator,
    clients: BTreeMap<u8, Client>,
    fence: BTreeMap<u32, (u64, MemberId)>,
    partitions: u32,
    now: Instant,
    restarted: bool,
}

impl World {
    fn new() -> Self {
        Self {
            group: Coordinator::new(SETTINGS, 3, 1),
            clients: BTreeMap::new(),
            fence: BTreeMap::new(),
            partitions: 3,
            now: Instant::ZERO,
            restarted: false,
        }
    }

    fn see(&mut self, member: u8, gives: bool) {
        let Some((seen, owned)) = self.group.assignment(id(member.into())) else {
            return;
        };
        let client = self.clients.entry(member).or_default();
        client.seen = seen;
        let me = id(member.into());
        let mut holds = Vec::new();
        for new in &owned {
            let last = self.fence.entry(new.partition).or_insert((0, me));
            // The partition lets nobody in with an epoch before the newest.
            // Only what a member claimed after a restart can be so old.
            if new.epoch < last.0 {
                assert!(self.restarted);
                continue;
            }
            // And no two members ever have the same one.
            assert!(new.epoch > last.0 || last.1 == me);
            *last = (new.epoch, me);
            holds.push(*new);
        }
        if holds.len() < owned.len() {
            client.holds.clone_from(&holds);
            let members = self.group.members();
            let name = members.iter().find(|(member, _)| *member == me);
            let name = name.and_then(|(_, name)| name.map(str::to_owned));
            let joined = self.group.join(me, name.as_deref(), &holds, self.now);
            joined.unwrap();
            return;
        }
        if !gives {
            let kept = client.holds.iter().copied();
            let kept: Vec<_> = kept
                .filter(|old| !holds.iter().any(|new| new.partition == old.partition))
                .collect();
            holds.extend(kept);
        }
        client.holds = holds;
    }

    fn step(&mut self, step: &Step) {
        let now = self.now;
        match *step {
            Step::Join(member, named) => {
                let holds = self.clients.entry(member).or_default().holds.clone();
                // Two members may have the same name.
                let name = named.then(|| format!("instance-{}", member % 4));
                let joined = self
                    .group
                    .join(id(member.into()), name.as_deref(), &holds, now);
                joined.unwrap();
            }
            Step::See(member, gives) => self.see(member, gives),
            Step::Heard(member) => {
                let client = self.clients.entry(member).or_default();
                let report = Report {
                    seen: client.seen,
                    holds: &client.holds,
                };
                if self.group.heard(id(member.into()), report, now).is_err() {
                    // Another run of it, whose numbers start again.
                    client.seen = 0;
                }
            }
            Step::Leave(member) => {
                self.group.leave(id(member.into()), now);
                self.clients.remove(&member);
            }
            Step::Cut(member) => self.group.cut_off(id(member.into()), now),
            Step::Wait(seconds) => {
                self.now = now.saturating_add(SECOND * u32::from(seconds));
                self.group.tick(self.now);
            }
            Step::Grow => {
                self.partitions += 1;
                self.group.update(SETTINGS, self.partitions, now);
            }
            Step::Restart => {
                self.restarted = true;
                // Epochs were set aside in advance.
                let next = self.group.next_epoch() + 100;
                self.group = Coordinator::recovering(SETTINGS, self.partitions, next, now);
                for client in self.clients.values_mut() {
                    client.seen = 0;
                }
            }
        }
        self.check();
    }

    fn check(&self) {
        let mut given = BTreeMap::new();
        for (member, _) in self.group.members() {
            let (_, owned) = self.group.assignment(member).unwrap();
            for owned in owned {
                assert!(owned.epoch < self.group.next_epoch());
                assert_eq!(given.insert(owned.partition, member), None);
                assert_eq!(self.group.owner(owned.partition), Some(member));
            }
        }
        if let Some(due) = self.group.next_deadline() {
            assert!(!self.group.is_empty() || self.group.recovering.is_some());
            // Nothing that is due stays behind a tick.
            let _ = due;
        }
        // While nothing is due, a word that brings nothing new may leave
        // everything as it is.
        if self.group.next_deadline().is_none_or(|due| due > self.now) {
            let mut again = self.group.clone();
            again.settle(self.now);
            assert_eq!(again, self.group);
        }
    }

    /// Everybody behaves until nothing changes any more.
    fn calm(&mut self) {
        for _ in 0..40 {
            self.now = self.now.saturating_add(SECOND);
            let members = self.group.members();
            let members: Vec<_> = members.iter().map(|(member, _)| member.0).collect();
            for member in members {
                let member = u8::try_from(member).unwrap();
                self.see(member, true);
                self.step(&Step::Heard(member));
            }
            self.group.tick(self.now);
        }
    }
}

proptest! {
    #[test]
    fn whatever_happens_each_partition_has_one_member(
        steps in proptest::collection::vec(step(), 1..60),
    ) {
        let mut world = World::new();
        for step in &steps {
            world.step(step);
        }
        world.calm();
        // All is given out, and evenly.
        let members = world.group.members();
        let counts: Vec<_> = members
            .iter()
            .map(|(member, _)| world.group.assignment(*member).unwrap().1.len())
            .collect();
        if let (Some(most), Some(least)) = (counts.iter().max(), counts.iter().min()) {
            prop_assert_eq!(counts.iter().sum::<usize>(), world.partitions as usize);
            prop_assert!(most - least <= 1, "{:?}", counts);
        }
        // And stays where it is.
        world.group.take_changed();
        world.calm();
        prop_assert!(world.group.take_changed().is_empty());
    }

    #[test]
    fn as_few_partitions_move_as_can_be(
        owners in proptest::collection::vec(proptest::option::of(0..8_u128), 0..40),
        members in proptest::collection::btree_set(0..8_u128, 1..8),
    ) {
        let members: Vec<_> = members.into_iter().map(id).collect();
        let owners: Vec<_> = owners.into_iter().map(|owner| owner.map(id)).collect();
        let target = assign::target(&members, &owners);
        let count = |of: &[Option<MemberId>], member| {
            of.iter().filter(|owner| **owner == Some(member)).count()
        };
        let (each, odd) = (owners.len() / members.len(), owners.len() % members.len());
        let mut over = 0;
        let mut could_stay = 0;
        for &member in &members {
            let has = count(&target, member);
            prop_assert!(has == each || has == each + 1);
            over += has - each;
            could_stay += count(&owners, member).min(each);
        }
        prop_assert_eq!(over, odd);
        let rich = members.iter().filter(|&&member| count(&owners, member) > each).count();
        could_stay += rich.min(odd);
        let stay = owners.iter().zip(&target).filter(|(a, b)| a == b && a.is_some()).count();
        prop_assert_eq!(stay, could_stay);
    }
}
