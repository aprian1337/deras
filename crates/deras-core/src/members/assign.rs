// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Who should have which partition.

use std::collections::BTreeMap;

use super::MemberId;

/// Divides the partitions among `members`: every member gets as many as the
/// others, give or take one, and as few as possible change hands. `owners`
/// says who has each now. The result is `None` everywhere if there are no
/// members.
pub(super) fn target(members: &[MemberId], owners: &[Option<MemberId>]) -> Vec<Option<MemberId>> {
    if members.is_empty() {
        return vec![None; owners.len()];
    }
    let mut has: BTreeMap<MemberId, usize> = members.iter().map(|&id| (id, 0)).collect();
    for owner in owners.iter().flatten() {
        if let Some(count) = has.get_mut(owner) {
            *count += 1;
        }
    }
    // Whoever has the most now keeps the odd ones. The sort is stable, so
    // among equals the one who joined first does.
    let mut order = members.to_vec();
    order.sort_by_key(|id| core::cmp::Reverse(has[id]));
    let (each, odd) = (owners.len() / members.len(), owners.len() % members.len());
    let mut room: BTreeMap<MemberId, usize> = order
        .iter()
        .enumerate()
        .map(|(at, &id)| (id, each + usize::from(at < odd)))
        .collect();
    let mut target: Vec<_> = owners
        .iter()
        .map(|&owner| {
            let left = room.get_mut(&owner?)?;
            *left = left.checked_sub(1)?;
            owner
        })
        .collect();
    let mut hungry = order.iter().copied().cycle();
    for wanted in target.iter_mut().filter(|wanted| wanted.is_none()) {
        // The rooms add up to the partitions, so somebody has room.
        *wanted = hungry.by_ref().take(members.len()).find(|id| room[id] > 0);
        if let Some(left) = wanted.and_then(|id| room.get_mut(&id)) {
            *left -= 1;
        }
    }
    target
}
