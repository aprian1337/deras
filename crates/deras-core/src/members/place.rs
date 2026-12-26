// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! How far a consumer group got on one partition, and who may say so.

use crate::share::journal::{Change, Image, Writer};

/// A newer owner has the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("another member has the partition since epoch {newest}, and this one had it with {epoch}")]
pub struct Fenced {
    /// The epoch that came.
    pub epoch: u64,
    /// The newest one known.
    pub newest: u64,
}

/// Why an offset was not committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CommitError {
    /// It came from a member that does not own the partition any more.
    #[error(transparent)]
    Fenced(#[from] Fenced),
    /// The log does not go that far.
    #[error("offset {offset} is past the partition's end, {end}")]
    PastEnd {
        /// The offset.
        offset: u64,
        /// Where the log ends.
        end: u64,
    },
}

/// The committed offset of a consumer group on one partition, with the epoch
/// of its owner. Whoever drives it writes the changes to the partition's
/// journal before it answers.
///
/// ```
/// use deras_core::members::Place;
///
/// let mut place = Place::new(100);
/// place.attach(7)?;
/// assert_eq!(place.commit(7, 120, 500)?, 120);
/// assert_eq!(place.commit(7, 110, 500)?, 120, "it never goes back");
/// place.attach(9)?;
/// assert!(place.commit(7, 130, 500).is_err(), "another has it now");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Place {
    committed: u64,
    owner: u64,
    /// Whether a seek raised `owner`, and nobody came since.
    vacant: bool,
    /// What the journal has of the two.
    written: (u64, u64),
}

impl Place {
    /// A new group's, which begins at `start`.
    #[must_use]
    pub const fn new(start: u64) -> Self {
        Self {
            committed: start,
            owner: 0,
            vacant: true,
            written: (start, 0),
        }
    }

    /// As the journal has it.
    #[must_use]
    pub const fn restore(image: &Image) -> Self {
        Self {
            committed: image.start(),
            owner: image.owner(),
            vacant: false,
            written: (image.start(), image.owner()),
        }
    }

    /// The newest epoch that came.
    #[must_use]
    pub const fn owner(&self) -> u64 {
        self.owner
    }

    /// The offset the group reads next.
    #[must_use]
    pub const fn committed(&self) -> u64 {
        self.committed
    }

    /// A member comes for the partition that it was given with `epoch`. From
    /// now on nothing with a lower one counts. The same member may come more
    /// than once.
    ///
    /// # Errors
    ///
    /// If a newer one came before.
    pub fn attach(&mut self, epoch: u64) -> Result<(), Fenced> {
        self.check(epoch)?;
        (self.owner, self.vacant) = (epoch, false);
        Ok(())
    }

    /// The owner with `epoch` is done with everything before `offset`.
    /// Returns the offset that is committed now, which is a higher one if
    /// that was committed before.
    ///
    /// # Errors
    ///
    /// If another member has the partition, or the log ends at `end`, before
    /// `offset`.
    pub fn commit(&mut self, epoch: u64, offset: u64, end: u64) -> Result<u64, CommitError> {
        self.attach(epoch)?;
        if offset > end {
            return Err(CommitError::PastEnd { offset, end });
        }
        self.advance(offset);
        Ok(self.committed)
    }

    /// Nothing before `offset` is left for the group.
    pub fn advance(&mut self, offset: u64) {
        self.committed = self.committed.max(offset);
    }

    /// Has the group go on from `offset`, forwards or back. Whoever owns the
    /// partition has to get it anew.
    pub const fn seek(&mut self, offset: u64) {
        self.committed = offset;
        if !self.vacant {
            self.owner = self.owner.saturating_add(1);
            self.vacant = true;
        }
    }

    /// Whether the journal lacks something.
    #[must_use]
    pub fn has_changes(&self) -> bool {
        self.written != (self.committed, self.owner)
    }

    /// Writes what the journal lacks.
    pub fn write_changes(&mut self, out: &mut Writer<'_>) {
        if self.committed != self.written.0 {
            out.change(&Change::Committed(self.committed));
        }
        if self.owner != self.written.1 {
            out.change(&Change::Owner(self.owner));
        }
        self.written = (self.committed, self.owner);
    }

    /// Writes all there is.
    pub fn snapshot(&mut self, out: &mut Writer<'_>) {
        out.change(&Change::Create {
            start: self.committed,
        });
        self.written = (self.committed, 0);
        self.write_changes(out);
    }

    const fn check(&self, epoch: u64) -> Result<(), Fenced> {
        if epoch < self.owner {
            return Err(Fenced {
                epoch,
                newest: self.owner,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use deras_proto::SubscriptionUid;

    use super::*;
    use crate::share::journal::Images;

    const GROUP: SubscriptionUid = SubscriptionUid::new(7);

    /// What the journal makes of `write`, after `images`.
    fn replayed(images: &mut Images, write: impl FnOnce(&mut Writer<'_>)) -> Place {
        let mut record = Vec::new();
        let mut writer = Writer::new(&mut record);
        writer.group(GROUP);
        write(&mut writer);
        images.replay(&record).unwrap();
        Place::restore(images.get(GROUP).unwrap())
    }

    #[test]
    fn an_epoch_in_the_journal_only_goes_up() {
        for change in [Change::Owner, Change::Reserved] {
            let mut images = Images::default();
            replayed(&mut images, |writer| Place::new(0).snapshot(writer));
            for epoch in [3, 3, 4] {
                replayed(&mut images, |writer| writer.change(&change(epoch)));
            }
            let image = images.get(GROUP).unwrap();
            let epochs = [image.owner(), image.reserved()];
            let written = matches!(change(4), Change::Owner(_));
            assert_eq!(epochs, if written { [4, 0] } else { [0, 4] });
            assert_eq!(image.idle_since_ms(), 0);
            replayed(&mut images, |writer| writer.change(&Change::Idle(7)));
            assert_eq!(images.get(GROUP).unwrap().idle_since_ms(), 7);
            let mut record = Vec::new();
            let mut writer = Writer::new(&mut record);
            writer.group(GROUP);
            writer.change(&change(3));
            assert!(images.replay(&record).is_err());
        }
    }

    #[test]
    fn only_the_newest_owner_counts() {
        let mut place = Place::new(5);
        place.attach(3).unwrap();
        place.attach(3).unwrap();
        assert_eq!(place.commit(3, 10, 10), Ok(10));
        place.attach(4).unwrap();
        let fenced = Fenced {
            epoch: 3,
            newest: 4,
        };
        assert_eq!(place.attach(3), Err(fenced));
        assert_eq!(place.commit(3, 11, 20), Err(CommitError::Fenced(fenced)));
        assert_eq!(place.committed(), 10);
    }

    #[test]
    fn a_commit_goes_forwards_and_within_the_log() {
        let mut place = Place::new(5);
        assert_eq!(place.commit(1, 4, 10), Ok(5));
        let past = CommitError::PastEnd {
            offset: 11,
            end: 10,
        };
        assert_eq!(place.commit(1, 11, 10), Err(past));
        assert_eq!(place.committed(), 5);
    }

    #[test]
    fn a_seek_goes_both_ways_and_ends_the_owner() {
        let mut place = Place::new(5);
        place.commit(2, 9, 10).unwrap();
        place.seek(8);
        place.seek(3);
        assert_eq!(place.committed(), 3);
        assert!(place.commit(2, 9, 10).is_err());
        assert_eq!(place.commit(3, 9, 10), Ok(9));
    }

    #[test]
    fn the_journal_gets_every_change_once() {
        let mut images = Images::default();
        let mut place = Place::new(5);
        assert!(!place.has_changes());
        let start = |out: &mut Writer<'_>| out.change(&Change::Create { start: 5 });
        assert_eq!(replayed(&mut images, start).committed(), 5);
        place.attach(3).unwrap();
        assert!(place.has_changes());
        let restored = replayed(&mut images, |out| place.write_changes(out));
        assert_eq!(restored, place);
        assert!(!place.has_changes());
        place.commit(3, 8, 10).unwrap();
        assert!(place.has_changes());
        replayed(&mut images, |out| place.write_changes(out));
        place.seek(2);
        assert_eq!(
            replayed(&mut images, |out| place.write_changes(out)).committed(),
            2
        );
        let mut images = Images::default();
        let restored = replayed(&mut images, |out| place.snapshot(out));
        assert_eq!((restored.committed(), restored.owner()), (2, 4));
        assert!(!place.has_changes());
    }

    #[test]
    fn a_log_that_lost_its_end_takes_the_offset_with_it() {
        let mut images = Images::default();
        let mut place = Place::new(5);
        place.commit(3, 8, 10).unwrap();
        replayed(&mut images, |out| place.snapshot(out));
        let mut image = images.remove(GROUP).unwrap();
        image.cut(6);
        let restored = Place::restore(&image);
        assert_eq!(restored.committed(), 6);
        assert_eq!(restored.owner, 3);
    }
}
