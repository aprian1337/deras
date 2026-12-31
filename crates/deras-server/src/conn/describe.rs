// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The answers a session builds from the node's [`View`] alone:
//! `Metadata`, `DescribeStream`, the same for subscriptions, and what a
//! change leaves behind.
//! None of them is on the hot path; each allocates what its answer holds.

use std::fmt::Write as _;

use deras_core::share::Mode;
use deras_meta::{Source, Start};
use deras_proto::api::{
    AlterSubscriptionResponse, ApiKey, ConfigSource, ConfigValue, CreateStreamResponse,
    CreateSubscriptionResponse, DescribeStreamRequest, DescribeStreamResponse,
    DescribeSubscriptionRequest, DescribeSubscriptionResponse, GroupMember, List,
    ListSubscriptionsRequest, ListSubscriptionsResponse, MetadataRequest, MetadataResponse,
    NodeInfo, PartitionInfo, PartitionMetadata, Status, StreamDescription, StreamMetadata,
    StreamRef, SubscriptionDescription, SubscriptionMode, SubscriptionPartition, SubscriptionStart,
    SubscriptionSummary, SubscriptionTrouble,
};
use deras_proto::error::ErrorCode;
use deras_proto::frame::Header;
use deras_proto::subject::Pattern;
use deras_proto::{MemberId, NodeId, StreamUid, SubscriptionUid};

use super::{MAX_METADATA_STREAMS, Node, error, send};
use crate::engine::{StreamView, SubscriptionView, View};

/// The streams a `Metadata` request asks for, by name or as a page, and the
/// name to put in the next page's token; or why the request is refused.
fn select<'v>(
    request: &MetadataRequest<'_>,
    view: &'v View,
) -> Result<(Vec<Option<&'v StreamView>>, Option<&'v str>), &'static str> {
    let after = match request.page_token.map(read_token) {
        None => None,
        Some(Some(after)) => Some(after),
        Some(None) => {
            return Err("page_token was not given by this node; send the request without it");
        }
    };
    if !request.streams.is_empty() {
        if after.is_some() {
            return Err("a page_token pages through every stream; send it without stream names");
        }
        let named = request
            .streams
            .iter()
            .map(|name| view.named(name).map(|s| &**s));
        return Ok((named.collect(), None));
    }
    let size = match request.page_size {
        0 => MAX_METADATA_STREAMS,
        n => (n as usize).min(MAX_METADATA_STREAMS),
    };
    // Every stream name sorts after the empty string.
    let mut streams = view.streams_after(after.unwrap_or(""));
    let page: Vec<Option<&StreamView>> = streams.by_ref().take(size).map(|s| Some(&**s)).collect();
    let next = if streams.next().is_some() {
        page.last().and_then(|s| s.map(|s| s.name.as_str()))
    } else {
        None
    };
    Ok((page, next))
}

/// Answers `Metadata`: this node, its shared port and the port of each
/// shard, then the streams named, or a page of every stream by name. A
/// page token is the name of the last stream on the page before.
pub(super) fn metadata(
    out: &mut Vec<u8>,
    header: &Header,
    request: &MetadataRequest<'_>,
    node: &Node,
    host: &str,
    view: &View,
    message: &mut String,
) {
    if request.streams.len() > MAX_METADATA_STREAMS {
        message.clear();
        let _ = write!(
            message,
            "the request names {} streams; name at most {MAX_METADATA_STREAMS}, or none for all",
            request.streams.len()
        );
        error(out, header, ErrorCode::INVALID_REQUEST, message);
        return;
    }
    let (page, next) = match select(request, view) {
        Ok(selected) => selected,
        Err(refusal) => {
            error(out, header, ErrorCode::INVALID_REQUEST, refusal);
            return;
        }
    };
    let nodes = [NodeInfo::new(
        NodeId::new(0),
        host,
        node.port,
        List::new(&node.shard_ports),
    )];
    let subjects: Vec<Vec<&str>> = page
        .iter()
        .map(|stream| {
            stream.map_or_else(Vec::new, |s| {
                s.subjects.iter().map(Pattern::as_str).collect()
            })
        })
        .collect();
    let partitions: Vec<Vec<PartitionMetadata>> = page
        .iter()
        .map(|stream| {
            stream.map_or_else(Vec::new, |s| {
                s.partitions
                    .iter()
                    .map(|p| {
                        PartitionMetadata::new(
                            p.uid,
                            p.index,
                            p.hash_first,
                            p.hash_last,
                            NodeId::new(0),
                            p.shard,
                        )
                    })
                    .collect()
            })
        })
        .collect();
    let names: Vec<&str> = if request.streams.is_empty() {
        page.iter()
            .map(|s| s.map_or("", |s| s.name.as_str()))
            .collect()
    } else {
        request.streams.iter().collect()
    };
    let streams: Vec<StreamMetadata<'_>> = page
        .iter()
        .enumerate()
        .map(|(i, stream)| match stream {
            Some(s) => StreamMetadata::new(
                ErrorCode::NONE,
                s.uid,
                names[i],
                s.epoch,
                List::new(&subjects[i]),
                List::new(&partitions[i]),
            ),
            None => StreamMetadata::new(
                ErrorCode::UNKNOWN_STREAM,
                StreamUid::new(0),
                names[i],
                0,
                List::new(&[]),
                List::new(&[]),
            ),
        })
        .collect();
    let token = next.map(write_token);
    let response = MetadataResponse::new(
        Status::OK,
        List::new(&nodes),
        List::new(&streams),
        token.as_deref(),
    );
    send(out, header, &response);
}

/// The first byte of every page token this node gives: the format, so a
/// later one can change what follows.
const TOKEN_V0: u8 = 0xD0;

/// A page token for the page after the stream `name`. Tokens are opaque to
/// clients (PLAN 16.4).
fn write_token(name: &str) -> Vec<u8> {
    let mut token = Vec::with_capacity(name.len() + 1);
    token.push(TOKEN_V0);
    token.extend_from_slice(name.as_bytes());
    token
}

/// The stream name a page token holds, or `None` if this node did not
/// give it.
fn read_token(token: &[u8]) -> Option<&str> {
    match token.split_first() {
        Some((&TOKEN_V0, name)) => core::str::from_utf8(name).ok(),
        _ => None,
    }
}

/// Answers `DescribeStream`.
pub(super) fn describe(
    out: &mut Vec<u8>,
    header: &Header,
    request: &DescribeStreamRequest<'_>,
    view: &View,
) {
    let stream = match request.stream {
        StreamRef::Uid(uid) => view.stream(uid),
        StreamRef::Name(name) => view.named(name),
        _ => None,
    };
    let Some(stream) = stream else {
        error(
            out,
            header,
            ErrorCode::UNKNOWN_STREAM,
            "no such stream; list the streams with Metadata to see their names and ids",
        );
        return;
    };
    with_description(stream, |description| {
        send(
            out,
            header,
            &DescribeStreamResponse::new(Status::OK, Some(description)),
        );
    });
}

/// Answers a change that leaves `uid` as the view shows it, with the
/// change's own response type.
pub(super) fn answer_stream(out: &mut Vec<u8>, header: &Header, view: &View, uid: StreamUid) {
    let Some(stream) = view.stream(uid) else {
        // The stream changed again before this answer was written.
        error(
            out,
            header,
            ErrorCode::UNKNOWN_STREAM,
            "the stream was deleted right after the change; describe it again",
        );
        return;
    };
    with_description(stream, |description| {
        if header.api_key == ApiKey::ALTER_STREAM {
            send(
                out,
                header,
                &deras_proto::api::AlterStreamResponse::new(Status::OK, Some(description)),
            );
        } else {
            send(
                out,
                header,
                &CreateStreamResponse::new(Status::OK, Some(description)),
            );
        }
    });
}

/// Calls `then` with the description of `stream`, as `DescribeStream`
/// answers it.
fn with_description(stream: &StreamView, then: impl FnOnce(StreamDescription<'_>)) {
    let subjects: Vec<&str> = stream.subjects.iter().map(Pattern::as_str).collect();
    let configs: Vec<ConfigValue<'_>> = stream
        .explicit
        .effective()
        .map(|(name, value, source)| {
            let source = match source {
                Source::Stream => ConfigSource::Stream,
                _ => ConfigSource::Default,
            };
            ConfigValue::new(name, value, source)
        })
        .collect();
    let partitions: Vec<PartitionInfo> = stream
        .partitions
        .iter()
        .map(|p| PartitionInfo::new(p.uid, p.index, p.offsets.start(), p.offsets.end()))
        .collect();
    then(StreamDescription::new(
        &stream.name,
        stream.uid,
        stream.epoch,
        List::new(&subjects),
        List::new(&configs),
        List::new(&partitions),
    ));
}

/// The subscriptions of a stream a request names, or an answer that says
/// that there is no such stream.
fn stream_of<'v>(
    out: &mut Vec<u8>,
    header: &Header,
    stream: StreamRef<'_>,
    view: &'v View,
) -> Option<&'v StreamView> {
    let found = match stream {
        StreamRef::Uid(uid) => view.stream(uid),
        StreamRef::Name(name) => view.named(name),
        _ => None,
    };
    if found.is_none() {
        error(
            out,
            header,
            ErrorCode::UNKNOWN_STREAM,
            "no such stream; list the streams with Metadata to see their names and ids",
        );
    }
    found.map(|stream| &**stream)
}

/// Answers `DescribeSubscription`.
pub(super) fn describe_subscription(
    out: &mut Vec<u8>,
    header: &Header,
    request: &DescribeSubscriptionRequest<'_>,
    view: &View,
) {
    let Some(stream) = stream_of(out, header, request.stream, view) else {
        return;
    };
    match stream.subscription_named(request.name) {
        Some(subscription) => send_subscription(out, header, stream, subscription),
        None => error(
            out,
            header,
            ErrorCode::UNKNOWN_SUBSCRIPTION,
            "the stream has no such subscription; ListSubscriptions names those it has",
        ),
    }
}

/// Answers `ListSubscriptions`.
pub(super) fn list_subscriptions(
    out: &mut Vec<u8>,
    header: &Header,
    request: &ListSubscriptionsRequest<'_>,
    view: &View,
) {
    let Some(stream) = stream_of(out, header, request.stream, view) else {
        return;
    };
    let subscriptions: Vec<_> = stream
        .subscriptions
        .iter()
        .map(|sub| {
            let now: Vec<_> = sub
                .standings
                .iter()
                .map(|standings| standings.get())
                .collect();
            let consumers: u64 = now.iter().map(|now| now.consumers).sum();
            SubscriptionSummary::new(
                &sub.name,
                sub.uid,
                sub.epoch,
                mode_of(sub.config.mode),
                now.iter().map(|now| now.backlog).sum(),
                now.iter().map(|now| now.in_flight).sum(),
                u32::try_from(consumers).unwrap_or(u32::MAX),
            )
        })
        .collect();
    let response = ListSubscriptionsResponse::new(Status::OK, List::new(&subscriptions));
    send(out, header, &response);
}

/// Answers a change that leaves a subscription as the view shows it.
pub(super) fn answer_subscription(
    out: &mut Vec<u8>,
    header: &Header,
    view: &View,
    stream: StreamUid,
    subscription: SubscriptionUid,
) {
    let found = view.stream(stream);
    match found.and_then(|stream| Some((stream, stream.subscription(subscription)?))) {
        Some((stream, subscription)) => send_subscription(out, header, stream, subscription),
        // It changed again before this answer was written.
        None => error(
            out,
            header,
            ErrorCode::UNKNOWN_SUBSCRIPTION,
            "the subscription was deleted right after the change; describe it again",
        ),
    }
}

/// Sends the description of a subscription, in the response to `header`.
fn send_subscription(
    out: &mut Vec<u8>,
    header: &Header,
    stream: &StreamView,
    subscription: &SubscriptionView,
) {
    let configs: Vec<ConfigValue<'_>> = subscription
        .explicit
        .effective()
        .map(|(name, value, source)| {
            let source = match source {
                Source::Stream => ConfigSource::Subscription,
                _ => ConfigSource::Default,
            };
            ConfigValue::new(name, value, source)
        })
        .collect();
    let partitions: Vec<_> = stream
        .partitions
        .iter()
        .zip(&subscription.standings)
        .map(|(partition, standings)| {
            let now = standings.get();
            SubscriptionPartition::new(
                partition.uid,
                partition.index,
                now.oldest.into(),
                now.backlog,
                now.in_flight,
                now.waiting,
                now.dying,
                u32::try_from(now.consumers).unwrap_or(u32::MAX),
            )
        })
        .collect();
    let filter = subscription.filter.as_ref().map(ToString::to_string);
    let start = match subscription.start {
        Start::Earliest => SubscriptionStart::Earliest,
        Start::Latest => SubscriptionStart::Latest,
        Start::Timestamp(ms) => SubscriptionStart::Timestamp(ms),
    };
    let members = subscription.members.get();
    let owned: Vec<_> = members
        .iter()
        .map(|member| List::new(&member.partitions))
        .collect();
    let members: Vec<_> = members
        .iter()
        .zip(owned)
        .map(|(member, partitions)| {
            GroupMember::new(
                MemberId::new(member.id.0),
                member.instance.as_deref(),
                partitions,
            )
        })
        .collect();
    let description = Some(SubscriptionDescription::new(
        &subscription.name,
        subscription.uid,
        stream.uid,
        subscription.epoch,
        mode_of(subscription.config.mode),
        filter.as_deref(),
        start,
        List::new(&configs),
        List::new(&partitions),
        List::new(&members),
    ));
    match header.api_key {
        ApiKey::CREATE_SUBSCRIPTION => {
            send(
                out,
                header,
                &CreateSubscriptionResponse::new(Status::OK, description),
            );
        }
        ApiKey::ALTER_SUBSCRIPTION => {
            send(
                out,
                header,
                &AlterSubscriptionResponse::new(Status::OK, description),
            );
        }
        _ => {
            let troubles = troubles(stream, subscription);
            let mut response = DescribeSubscriptionResponse::new(Status::OK, description);
            response.troubles = (!troubles.is_empty()).then(|| List::new(&troubles));
            send(out, header, &response);
        }
    }
}

/// The partitions where something keeps a subscription from its messages.
fn troubles(stream: &StreamView, subscription: &SubscriptionView) -> Vec<SubscriptionTrouble> {
    let partitions = stream.partitions.iter().zip(&subscription.standings);
    partitions
        .map(|(partition, standings)| (partition.index, standings.get()))
        .filter(|(_, now)| now.dead_letter_error.is_some() || now.rests_until_ms != 0)
        .map(|(index, now)| {
            SubscriptionTrouble::new(
                index,
                now.dead_letter_error,
                now.refused,
                now.rests_until_ms,
            )
        })
        .collect()
}

const fn mode_of(mode: Mode) -> SubscriptionMode {
    match mode {
        Mode::Shared => SubscriptionMode::Shared,
        Mode::KeyShared => SubscriptionMode::KeyShared,
        Mode::Failover => SubscriptionMode::Failover,
        Mode::Exclusive => SubscriptionMode::Exclusive,
        Mode::Group => SubscriptionMode::Group,
    }
}
