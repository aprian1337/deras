// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The client and its admin calls against a real server of the same commit.

#![allow(clippy::unwrap_used, reason = "a test fails by panicking")]

mod support;

use std::str::FromStr;
use std::time::{Duration, Instant};

use deras::{Client, Error, ErrorCode, Message, Preset, SettingSource, Start};
use deras_embedded::Broker;
use opentelemetry::Context;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use support::{Network, take};

#[tokio::test]
async fn a_client_tries_each_server_and_says_why_none_answers() {
    let broker = Broker::start().await.unwrap();
    // Port 1 takes no connections.
    let url = format!("deras://127.0.0.1:1,{}", broker.address());
    for _ in 0..4 {
        Client::connect(&url).await.unwrap();
    }
    let error = Client::connect("deras://127.0.0.1:1").await.unwrap_err();
    assert!(matches!(error, Error::Connect { .. }), "{error}");
    assert!(
        error
            .to_string()
            .starts_with("cannot connect to 127.0.0.1:1: ")
    );
    let error = Client::connect("deras://no such host").await.unwrap_err();
    assert!(matches!(error, Error::Config(_)), "{error}");

    // Something that accepts and never answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let error = Client::builder(&silent.local_addr().unwrap().to_string())
        .connect_timeout(Duration::from_millis(50))
        .connect()
        .await
        .unwrap_err();
    assert!(
        error.to_string().ends_with("no answer within 50 ms"),
        "{error}"
    );
}

#[tokio::test]
async fn the_client_shows_its_configuration() {
    let broker = Broker::start().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("deras.toml");
    std::fs::write(&file, "app_name = \"billing\"\n[producer]\nlinger_ms = 9").unwrap();
    let client = Client::builder(&broker.url())
        .environment(false)
        .config_file(&file)
        .client_id("me")
        .connect()
        .await
        .unwrap();
    let text = client.effective_config().to_string();
    assert!(text.contains(&format!(
        "app_name = \"billing\"  # file {}\n",
        file.display()
    )));
    assert!(text.contains("client_id = \"me\"  # code\n"));
    broker.stream("orders").await.unwrap();
    let producer = client
        .stream("orders")
        .producer(Preset::HighThroughput)
        .build()
        .await
        .unwrap();
    let effective = producer.effective_config();
    assert_eq!(effective.get("producer.linger_ms").unwrap().value, "9");
    assert_eq!(
        effective.get("producer.batch_max_bytes").unwrap().value,
        "4194304"
    );
}

#[tokio::test]
async fn streams_are_created_changed_listed_and_deleted() {
    let broker = Broker::start().await.unwrap();
    let client = broker.client().await.unwrap();
    let admin = client.admin();
    let created = admin
        .create_stream("orders")
        .subjects(["orders.eu.>", "orders.us.>"])
        .partitions(2)
        .setting("retention_ms", "60000")
        .create()
        .await
        .unwrap();
    assert_eq!(created.subjects, ["orders.eu.>", "orders.us.>"]);
    assert_eq!(created.partitions.len(), 2);
    assert_eq!(created.setting("retention_ms"), Some("60000"));
    assert_eq!(created.setting("nothing"), None);
    assert_eq!(admin.describe_stream("orders").await.unwrap(), created);

    let error = admin.create_stream("orders").create().await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::STREAM_EXISTS));
    let error = admin
        .create_stream("other")
        .setting("retention_ms", "soon")
        .create()
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::INVALID_CONFIG), "{error}");

    let changed = admin
        .alter_stream("orders")
        .partitions(3)
        .setting("retention_bytes", "1000000")
        .reset("retention_ms")
        .apply()
        .await
        .unwrap();
    assert_eq!(changed.partitions.len(), 3);
    assert!(changed.epoch > created.epoch);
    let source = |name: &str| {
        let setting = changed.settings.iter().find(|s| s.name == name).unwrap();
        setting.source
    };
    assert_eq!(source("retention_bytes"), SettingSource::Stream);
    assert_eq!(source("retention_ms"), SettingSource::Default);

    // More than one page of them.
    for n in 0..150 {
        let create = admin.create_stream(format!("s{n:03}")).partitions(1);
        create.create().await.unwrap();
    }
    let listed = admin.list_streams().await.unwrap();
    assert_eq!(listed.len(), 151);
    assert!(listed.is_sorted_by(|a, b| a.name < b.name));
    assert_eq!(
        (listed[0].name.as_str(), listed[0].partitions),
        ("orders", 3)
    );

    admin.delete_stream("orders").await.unwrap();
    let error = admin.describe_stream("orders").await.unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::UNKNOWN_STREAM));
    assert_eq!(admin.list_streams().await.unwrap().len(), 150);
}

#[tokio::test]
async fn the_trace_of_the_caller_travels_with_the_message() {
    let broker = Broker::start().await.unwrap();
    let orders = broker.stream("orders").await.unwrap();
    let publish = orders.publish(Message::new("quiet"));
    publish.await.unwrap();
    let span = SpanContext::new(
        TraceId::from_hex("0af7651916cd43dd8448eb211c80319c").unwrap(),
        SpanId::from_hex("b7ad6b7169203331").unwrap(),
        TraceFlags::SAMPLED,
        true,
        TraceState::from_str("").unwrap(),
    );
    let producer = orders.producer(Preset::Default).build().await.unwrap();
    {
        let _active = Context::new().with_remote_span_context(span).attach();
        producer.send(Message::new("traced")).unwrap();
    }
    producer.flush().await.unwrap();
    let mut consumer = orders
        .consumer()
        .start(Start::Earliest)
        .build()
        .await
        .unwrap();
    let records = take(&mut consumer, 2).await;
    assert_eq!(records[0].header("traceparent"), None);
    assert_eq!(
        records[1].header("traceparent"),
        Some(&b"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"[..])
    );
}

#[tokio::test]
async fn a_handler_runs_in_the_trace_of_the_message() {
    let broker = Broker::start().await.unwrap();
    let jobs = broker.queue("jobs").await.unwrap();
    let publish = |parent: &'static str| {
        let message = Message::new("null").header("traceparent", parent);
        jobs.publish(message.header("tracestate", "vendor=1"))
    };
    let (send, mut seen) = tokio::sync::mpsc::unbounded_channel();
    for (parent, trace) in [
        (
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            Some("0af7651916cd43dd8448eb211c80319c"),
        ),
        // A later version, with more to it.
        (
            "01-0af7651916cd43dd8448eb211c80319d-b7ad6b7169203331-00-more",
            Some("0af7651916cd43dd8448eb211c80319d"),
        ),
        (
            "ff-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            None,
        ),
        (
            "00-00000000000000000000000000000000-b7ad6b7169203331-01",
            None,
        ),
        ("00-0af7651916cd43dd8448eb211c80319c-b7ad-01", None),
        ("nonsense", None),
    ] {
        publish(parent).await.unwrap();
        let consumer = jobs.consumer().build().await.unwrap();
        let handle = consumer.stop_handle();
        let send = send.clone();
        let work = consumer.consume(move |(): ()| {
            let span = Context::current().span().span_context().clone();
            send.send(span).unwrap();
            handle.stop();
            async {}
        });
        work.await.unwrap();
        let span = seen.recv().await.unwrap();
        let expected = trace.map(|trace| TraceId::from_hex(trace).unwrap());
        assert_eq!(
            span.is_valid().then(|| span.trace_id()),
            expected,
            "{parent}"
        );
        if expected.is_some() {
            assert_eq!(span.trace_state().get("vendor"), Some("1"));
            assert_eq!(span.is_sampled(), parent.contains("-01"));
        }
    }
}

#[tokio::test]
async fn a_server_that_says_nothing_is_given_up_after_the_timeout() {
    let broker = Broker::start().await.unwrap();
    let network = Network::new(broker.address()).await;
    let client = Client::builder(&format!("deras://{}", network.address()))
        .environment(false)
        .request_timeout(Duration::from_millis(300))
        .connect()
        .await
        .unwrap();
    network.silence(true);
    let started = Instant::now();
    let error = client.admin().list_streams().await.unwrap_err();
    assert_eq!(error.to_string(), "no answer to Metadata within 300 ms");
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(started.elapsed() < Duration::from_secs(3));

    network.silence(false);
    assert_eq!(client.admin().list_streams().await.unwrap(), []);
}
