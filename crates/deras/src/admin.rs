// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Creating, changing and looking up streams.

use deras_proto::api::{
    AlterStreamRequest, AlterStreamResponse, ConfigChange, ConfigEntry, ConfigSource, ConfigValue,
    CreateStreamRequest, CreateStreamResponse, DeleteStreamRequest, DeleteStreamResponse,
    DescribeStreamRequest, DescribeStreamResponse, List, MetadataRequest, MetadataResponse, Status,
    StreamDescription, StreamRef,
};
use deras_proto::{Offset, RequestToken, StreamUid};
use serde::Serialize;

use crate::Error;
use crate::client::Client;
use crate::cluster::Cluster;
use crate::wire::{self, Refusal};

/// Where the value of a setting comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SettingSource {
    /// The built-in default.
    Default,
    /// The node's configuration.
    Node,
    /// The stream itself.
    Stream,
    /// The subscription itself.
    Subscription,
}

/// One setting of a stream or a subscription, as it is in force.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Setting {
    /// Its name, such as `retention_ms`.
    pub name: String,
    /// Its value, as text.
    pub value: String,
    /// Where the value comes from.
    pub source: SettingSource,
}

impl Setting {
    pub(crate) fn new(config: &ConfigValue<'_>) -> Self {
        Self {
            name: config.name.to_owned(),
            value: config.value.to_owned(),
            source: match config.source {
                ConfigSource::Default => SettingSource::Default,
                ConfigSource::Node => SettingSource::Node,
                ConfigSource::Stream => SettingSource::Stream,
                // Or the newest source there is, if this build does not know
                // it: the most specific one.
                _ => SettingSource::Subscription,
            },
        }
    }
}

/// One partition of a stream and what it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct PartitionInfo {
    /// Its number in the stream, from 0.
    pub index: u32,
    /// The first offset it still holds.
    #[serde(serialize_with = "number")]
    pub start_offset: Offset,
    /// The offset the next record gets.
    #[serde(serialize_with = "number")]
    pub end_offset: Offset,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
pub(crate) fn number<S: serde::Serializer>(
    offset: &Offset,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_u64(offset.get())
}

/// A stream, its settings and its partitions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct StreamInfo {
    /// Its name.
    pub name: String,
    /// Its ID, as 32 hexadecimal digits. A stream that is deleted and created
    /// again gets another.
    pub id: String,
    /// Goes up with every change to the stream.
    pub epoch: u64,
    /// The subject patterns it captures.
    pub subjects: Vec<String>,
    /// Every setting in force.
    pub settings: Vec<Setting>,
    /// Its partitions, in order.
    pub partitions: Vec<PartitionInfo>,
    #[serde(skip)]
    pub(crate) uid: StreamUid,
}

impl StreamInfo {
    /// The value of a setting in force, such as `retention_ms`.
    #[must_use]
    pub fn setting(&self, name: &str) -> Option<&str> {
        self.settings
            .iter()
            .find(|setting| setting.name == name)
            .map(|setting| setting.value.as_str())
    }

    fn new(description: &StreamDescription<'_>) -> Self {
        Self {
            name: description.name.to_owned(),
            id: description.stream_uid.to_string(),
            uid: description.stream_uid,
            epoch: description.epoch,
            subjects: description.subjects.iter().map(str::to_owned).collect(),
            settings: description
                .configs
                .iter()
                .map(|config| Setting::new(&config))
                .collect(),
            partitions: description
                .partitions
                .iter()
                .map(|partition| PartitionInfo {
                    index: partition.index,
                    start_offset: partition.start_offset,
                    end_offset: partition.end_offset,
                })
                .collect(),
        }
    }
}

/// Reads an answer that holds a stream.
pub(crate) fn read_stream(
    status: &Status<'_>,
    stream: Option<&StreamDescription<'_>>,
) -> Result<Result<StreamInfo, Refusal>, String> {
    match (Refusal::from_status(status), stream) {
        (Some(refusal), _) => Ok(Err(refusal)),
        (None, Some(stream)) => Ok(Ok(StreamInfo::new(stream))),
        (None, None) => Err("its answer holds no stream".into()),
    }
}

/// Looks up one stream.
pub(crate) async fn describe(cluster: &Cluster, name: &str) -> Result<StreamInfo, Error> {
    let request = DescribeStreamRequest::new(StreamRef::Name(name));
    cluster
        .request("DescribeStream", &request, |meta| {
            match wire::response::<DescribeStreamResponse<'_>>(meta)? {
                Ok(response) => read_stream(&response.status, response.stream.as_ref()),
                Err(refusal) => Ok(Err(refusal)),
            }
        })
        .await
}

/// Names one change, so that sending it again after a lost answer does not
/// do it twice.
pub(crate) fn token() -> RequestToken {
    RequestToken::new(fastrand::u128(1..))
}

/// Creates, changes and looks up streams and their subscriptions.
///
/// ```
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let broker = deras_embedded::Broker::start().await?;
/// # let url = &broker.url();
/// let client = deras::Client::connect(url).await?;
/// let admin = client.admin();
/// admin
///     .create_stream("orders")
///     .partitions(3)
///     .setting("retention_ms", "86400000")
///     .create()
///     .await?;
/// for stream in admin.list_streams().await? {
///     println!("{}: {} partitions", stream.name, stream.partitions);
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Admin {
    client: Client,
}

/// A stream in a list.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct StreamSummary {
    /// Its name.
    pub name: String,
    /// Its ID, as in [`StreamInfo`].
    pub id: String,
    /// The subject patterns it captures.
    pub subjects: Vec<String>,
    /// How many partitions it has.
    pub partitions: u32,
}

impl Admin {
    pub(crate) const fn new(client: Client) -> Self {
        Self { client }
    }

    pub(crate) fn cluster(&self) -> &Cluster {
        self.client.cluster()
    }

    /// Starts describing a stream to create.
    pub fn create_stream(&self, name: impl Into<String>) -> CreateStream {
        CreateStream {
            admin: self.clone(),
            name: name.into(),
            subjects: Vec::new(),
            partitions: 0,
            settings: Vec::new(),
        }
    }

    /// Starts describing a change to a stream.
    pub fn alter_stream(&self, name: impl Into<String>) -> AlterStream {
        AlterStream {
            admin: self.clone(),
            name: name.into(),
            partitions: None,
            settings: Vec::new(),
        }
    }

    /// Looks up a stream, its settings, and how far its partitions go.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_stream` if there is none.
    pub async fn describe_stream(&self, name: &str) -> Result<StreamInfo, Error> {
        describe(self.cluster(), name).await
    }

    /// Every stream, by name.
    ///
    /// # Errors
    ///
    /// Why the server could not be asked.
    pub async fn list_streams(&self) -> Result<Vec<StreamSummary>, Error> {
        let mut streams = Vec::new();
        let mut token: Option<Vec<u8>> = None;
        loop {
            let request = MetadataRequest::new(List::new(&[]), 0, token.as_deref());
            let (page, next) = self
                .cluster()
                .request("Metadata", &request, read_page)
                .await?;
            streams.extend(page);
            token = next_page(token.as_deref(), next);
            if token.is_none() {
                break;
            }
        }
        streams.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(streams)
    }

    /// Deletes a stream and every record in it. This cannot be undone.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with `unknown_stream` if there is none.
    pub async fn delete_stream(&self, name: &str) -> Result<(), Error> {
        let stream = self.describe_stream(name).await?;
        let request = DeleteStreamRequest::new(stream.uid, stream.epoch, token());
        let result = self
            .cluster()
            .request("DeleteStream", &request, |meta| {
                Ok(match wire::response::<DeleteStreamResponse<'_>>(meta)? {
                    Ok(response) => Refusal::from_status(&response.status).map_or(Ok(()), Err),
                    Err(refusal) => Err(refusal),
                })
            })
            .await;
        self.cluster().forget(name);
        result
    }
}

pub(crate) type Page = (Vec<StreamSummary>, Option<Vec<u8>>);

pub(crate) fn read_page(meta: &[u8]) -> Result<Result<Page, Refusal>, String> {
    let response = match wire::response::<MetadataResponse<'_>>(meta)? {
        Ok(response) => response,
        Err(refusal) => return Ok(Err(refusal)),
    };
    if let Some(refusal) = Refusal::from_status(&response.status) {
        return Ok(Err(refusal));
    }
    let streams = response
        .streams
        .iter()
        .filter(|stream| stream.error_code.is_ok())
        .map(|stream| StreamSummary {
            name: stream.name.to_owned(),
            id: stream.stream_uid.to_string(),
            subjects: stream.subjects.iter().map(str::to_owned).collect(),
            partitions: u32::try_from(stream.partitions.len()).unwrap_or(u32::MAX),
        })
        .collect();
    Ok(Ok((streams, response.next_page_token.map(<[u8]>::to_vec))))
}

/// The page to ask for after the one at `token`, if there is one. A server
/// that names the same page again would never end, so that ends the list.
fn next_page(token: Option<&[u8]>, next: Option<Vec<u8>>) -> Option<Vec<u8>> {
    next.filter(|next| token != Some(next))
}

/// A stream to create.
#[derive(Debug)]
#[must_use = "nothing is created until `create`"]
pub struct CreateStream {
    admin: Admin,
    name: String,
    subjects: Vec<String>,
    partitions: u32,
    settings: Vec<(String, String)>,
}

impl CreateStream {
    /// The subject patterns the stream captures. If not set, its own name
    /// and every subject under it: `orders` and `orders.>`.
    pub fn subjects<S: Into<String>>(mut self, patterns: impl IntoIterator<Item = S>) -> Self {
        self.subjects = patterns.into_iter().map(Into::into).collect();
        self
    }

    /// How many partitions it has; the node's default if not set. It can
    /// grow later, but not shrink.
    pub const fn partitions(mut self, count: u32) -> Self {
        self.partitions = count;
        self
    }

    /// Sets one of the stream's settings, such as `retention_ms`.
    pub fn setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.push((name.into(), value.into()));
        self
    }

    /// Creates the stream.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with what is wrong and how to fix it, such as
    /// `stream_exists` or `subject_overlap`.
    pub async fn create(self) -> Result<StreamInfo, Error> {
        let mut subjects = self.subjects;
        if subjects.is_empty() {
            subjects = vec![self.name.clone(), format!("{}.>", self.name)];
        }
        let subjects: Vec<&str> = subjects.iter().map(String::as_str).collect();
        let settings: Vec<_> = self
            .settings
            .iter()
            .map(|(name, value)| ConfigEntry::new(name, value))
            .collect();
        let request = CreateStreamRequest::new(
            &self.name,
            List::new(&subjects),
            self.partitions,
            List::new(&settings),
            token(),
        );
        let created = self
            .admin
            .cluster()
            .request("CreateStream", &request, |meta| {
                match wire::response::<CreateStreamResponse<'_>>(meta)? {
                    Ok(response) => read_stream(&response.status, response.stream.as_ref()),
                    Err(refusal) => Ok(Err(refusal)),
                }
            })
            .await;
        self.admin.cluster().forget(&self.name);
        created
    }
}

/// A change to a stream.
#[derive(Debug)]
#[must_use = "nothing changes until `apply`"]
pub struct AlterStream {
    admin: Admin,
    name: String,
    partitions: Option<u32>,
    settings: Vec<(String, Option<String>)>,
}

impl AlterStream {
    /// Grows the stream to this many partitions. Keys that hash to a new
    /// partition move there, so records of one key can be in two.
    pub const fn partitions(mut self, count: u32) -> Self {
        self.partitions = Some(count);
        self
    }

    /// Sets one of the stream's settings.
    pub fn setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.push((name.into(), Some(value.into())));
        self
    }

    /// Lets a setting fall back to the node's default.
    pub fn reset(mut self, name: impl Into<String>) -> Self {
        self.settings.push((name.into(), None));
        self
    }

    /// Makes the change, unless someone else changed the stream in the
    /// moment between looking it up and changing it.
    ///
    /// # Errors
    ///
    /// [`Error::Server`] with what is wrong and how to fix it.
    pub async fn apply(self) -> Result<StreamInfo, Error> {
        let stream = self.admin.describe_stream(&self.name).await?;
        let settings: Vec<_> = self
            .settings
            .iter()
            .map(|(name, value)| ConfigChange::new(name, value.as_deref()))
            .collect();
        let request = AlterStreamRequest::new(
            stream.uid,
            stream.epoch,
            List::new(&settings),
            self.partitions,
            token(),
        );
        let changed = self
            .admin
            .cluster()
            .request("AlterStream", &request, |meta| {
                match wire::response::<AlterStreamResponse<'_>>(meta)? {
                    Ok(response) => read_stream(&response.status, response.stream.as_ref()),
                    Err(refusal) => Ok(Err(refusal)),
                }
            })
            .await;
        self.admin.cluster().forget(&self.name);
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_goes_on_until_no_page_or_the_same_page_follows() {
        let page = |name: &str| Some(name.as_bytes().to_vec());
        assert_eq!(next_page(None, page("b")), page("b"));
        assert_eq!(next_page(Some(b"b"), page("c")), page("c"));
        assert_eq!(next_page(Some(b"b"), page("b")), None);
        assert_eq!(next_page(Some(b"b"), None), None);
    }
}
