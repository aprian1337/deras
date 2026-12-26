// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! `deras dev`: a node to try things on.

use std::fmt::Write as _;

use deras::{Error, ErrorCode, Message};
use deras_embedded::Broker;
use deras_term::json::document;
use deras_term::{Diagnostic, Style, write_stderr};
use tokio::signal::ctrl_c;

use crate::cli::Dev;
use crate::connect::explain;
use crate::out::{Failed, Out, Outcome};

/// The stream that is there from the start.
const SAMPLE: &str = "sample";
const GREETINGS: [&str; 3] = [
    "hello from deras dev",
    "every line you produce is a record",
    "records stay after they are read",
];

pub(crate) async fn run(args: &Dev, out: Out) -> Outcome {
    let mut broker = Broker::builder()
        .listen(args.listen)
        .shards(args.shards.get());
    broker = match &args.data_dir {
        Some(path) => broker.data_dir(path),
        None => broker.temp_dir(),
    };
    if args.verbose {
        broker = broker.log(|line| write_stderr(&format!("{line}\n")));
    }
    let broker = broker.start().await.map_err(|e| {
        Failed::new(
            e.to_string(),
            "free that address, or pick another with --listen, such as --listen 127.0.0.1:0",
        )
    })?;
    if !args.no_sample {
        sample(&broker).await.map_err(|e| explain(&e))?;
    }
    announce(args, &broker, out)?;
    stopped().await;
    out.note(|_| "stopping\n".to_owned());
    broker
        .stop()
        .await
        .map_err(|e| Failed::new(e.to_string(), "run it again with --verbose to see its log"))
}

/// Creates the sample stream, unless a data directory has it already.
async fn sample(broker: &Broker) -> Result<(), Error> {
    let client = broker.client().await?;
    match client.admin().create_stream(SAMPLE).create().await {
        Err(e) if e.code() == Some(ErrorCode::STREAM_EXISTS) => return client.close().await,
        created => created?,
    };
    for greeting in GREETINGS {
        client
            .stream(SAMPLE)
            .publish(Message::new(greeting))
            .await?;
    }
    client.close().await
}

fn announce(args: &Dev, broker: &Broker, out: Out) -> Outcome {
    let url = broker.url();
    if out.is_json() {
        return out.result(&document("dev_node", 1, |doc| {
            doc.str("url", &url);
            doc.opt_str("sample_stream", (!args.no_sample).then_some(SAMPLE));
        }));
    }
    out.warn(&Diagnostic::warning(
        "this node is for development: anyone who can reach it can read and change everything",
        if args.data_dir.is_some() {
            "use `deras start` for data you need"
        } else {
            "use `deras start` for data you need; what this node holds is deleted when it stops"
        },
    ));
    out.note(|p| {
        let server = if broker.address().port() == deras::DEFAULT_PORT {
            String::new()
        } else {
            format!(" --server {url}")
        };
        let mut text = format!(
            "{} on {url}; Ctrl-C stops it\n",
            p.paint(Style::Success, "ready")
        );
        if !args.no_sample {
            for (what, command) in [
                ("read:   ", format!("deras tail {SAMPLE}{server}")),
                ("write:  ", format!("deras produce {SAMPLE} hello{server}")),
            ] {
                let _ = writeln!(text, "  {what}{}", p.paint(Style::Literal, &command));
            }
        }
        text
    });
    Ok(())
}

/// Waits for Ctrl-C, or for SIGTERM from whatever runs this.
pub(crate) async fn stopped() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    let _ = ctrl_c().await;
}
