// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Removing messages from a stream.

use deras_proto::api::{PurgeStreamRequest, PurgeStreamResponse};
use deras_proto::subject::Pattern;
use serde::Serialize;

use crate::admin::{Admin, number};
use crate::config::ConfigError;
use crate::consumer::Start;
use crate::wire::{self, Refusal};
use crate::{Error, Offset};

/// What a purge did to one partition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct PurgedPartition {
    /// The partition.
    pub partition: u32,
    /// Messages before this offset went.
    #[serde(serialize_with = "number")]
    pub before: Offset,
    /// The first offset the partition still keeps.
    #[serde(serialize_with = "number")]
    pub start: Offset,
    /// How many messages went, if the partition counts them: it does if its
    /// stream has limits, until a purge of one subject takes some of them.
    pub messages: Option<u64>,
}

/// Messages to remove from a stream for good.
#[derive(Debug)]
#[must_use = "nothing is removed until `purge`"]
pub struct PurgeStream {
    admin: Admin,
    name: String,
    before: Start,
    subject: Option<String>,
    partition: Option<u32>,
}

impl PurgeStream {
    /// Removes only messages whose subject matches this pattern, such as
    /// `orders.eu.>`.
    pub fn subject(mut self, pattern: impl Into<String>) -> Self {
        self.subject = Some(pattern.into());
        self
    }

    /// Removes messages of this partition only, instead of all.
    pub const fn partition(mut self, partition: u32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Removes the messages, and returns what became of each partition.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidSubject`] for a pattern that is none,
    /// [`Error::UnknownPartition`], [`Error::Config`] for an offset in a
    /// stream of several partitions, since each has its own, and
    /// [`Error::Server`] with what is wrong. On an error of the server, some
    /// partitions may be purged and others not; the same purge can be run
    /// again.
    pub async fn purge(self) -> Result<Vec<PurgedPartition>, Error> {
        if let Some(pattern) = &self.subject {
            Pattern::new(pattern).map_err(|source| Error::InvalidSubject {
                subject: pattern.clone(),
                source,
            })?;
        }
        let cluster = self.admin.cluster();
        let route = cluster.stream(&self.name).await?;
        let count = u32::try_from(route.partitions.len()).unwrap_or(u32::MAX);
        if matches!(self.before, Start::Offset(_)) && self.partition.is_none() && count > 1 {
            return Err(ConfigError::one(
                "before",
                "is an offset, and each partition has its own: name the partition as well",
            )
            .into());
        }
        let wanted = |index: &u32| self.partition.is_none_or(|partition| partition == *index);
        let partitions = (0..count).zip(&route.partitions);
        let partitions: Vec<_> = partitions.filter(|(index, _)| wanted(index)).collect();
        if let Some(partition) = self.partition.filter(|_| partitions.is_empty()) {
            return Err(Error::UnknownPartition {
                stream: self.name,
                partition,
                count,
            });
        }
        let mut purged = Vec::with_capacity(partitions.len());
        for (partition, of) in partitions {
            let to = self.before.position();
            let request = PurgeStreamRequest::new(of.uid, to, self.subject.as_deref());
            let read = |meta: &[u8]| read(meta, partition);
            purged.push(cluster.request("PurgeStream", &request, read).await?);
        }
        Ok(purged)
    }
}

impl Admin {
    /// Removes the messages of a stream before an offset, a time, or, with
    /// [`Start::Latest`], all there are, for good, whether they were read or
    /// not. Subscriptions go on after them.
    ///
    /// ```
    /// use deras::{Client, Start};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let broker = deras_embedded::Broker::start().await?;
    /// # broker.stream("orders").await?;
    /// # let client = Client::connect(&broker.url()).await?;
    /// client.stream("orders").publish("kept nowhere else").await?;
    /// let purged = client
    ///     .admin()
    ///     .purge_stream("orders", Start::Latest)
    ///     .subject("orders")
    ///     .purge()
    ///     .await?;
    /// println!("messages before {} are gone", purged[0].before);
    /// # Ok(())
    /// # }
    /// ```
    pub fn purge_stream(&self, name: impl Into<String>, before: Start) -> PurgeStream {
        PurgeStream {
            admin: self.clone(),
            name: name.into(),
            before,
            subject: None,
            partition: None,
        }
    }
}

pub(crate) fn read(
    meta: &[u8],
    partition: u32,
) -> Result<Result<PurgedPartition, Refusal>, String> {
    let response = match wire::response::<PurgeStreamResponse<'_>>(meta)? {
        Ok(response) => response,
        Err(refusal) => return Ok(Err(refusal)),
    };
    let purged = PurgedPartition {
        partition,
        before: response.before,
        start: response.log_start_offset,
        messages: response.purged,
    };
    Ok(Refusal::from_status(&response.status).map_or(Ok(purged), Err))
}
