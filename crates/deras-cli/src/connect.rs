// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The client a command talks to a node with.

use deras::{Client, Error, ErrorCode};
use deras_term::{Diagnostic, Exit};

use crate::cli::Connection;
use crate::out::Failed;

/// The server when nothing names one: `deras dev` on this machine.
const LOCAL: &str = "deras://localhost:7400";
/// The SDK's variable for the servers.
const SERVERS: &str = "DERAS_SERVERS";

/// Connects as the options say.
pub(crate) async fn connect(connection: &Connection) -> Result<Client, Failed> {
    let named = connection.client_config.is_some() || std::env::var_os(SERVERS).is_some();
    let mut builder = match &connection.server {
        Some(url) => Client::builder(url),
        None if named => Client::from_config(),
        None => Client::builder(LOCAL),
    };
    if let Some(path) = &connection.client_config {
        builder = builder.config_file(path);
    }
    builder
        .app_name("deras-cli")
        .connect()
        .await
        .map_err(|error| explain(&error))
}

/// What went wrong and what to do about it.
pub(crate) fn explain(error: &Error) -> Failed {
    let what = error.to_string();
    let exit = match error {
        Error::Config(_) => Exit::Config,
        _ => Exit::Failure,
    };
    Failed::Problem(Diagnostic::error(what, fix(error)), exit)
}

fn fix(error: &Error) -> String {
    let text = match error {
        // Why it could not be written says more than how long it took.
        Error::DeliveryTimeout {
            last: Some(last), ..
        } => return fix(last),
        Error::Config(_) => {
            "correct the client's options: they come from --server, \
             --client-config, and DERAS_* variables"
        }
        Error::Connect { .. } => {
            "check that a node runs there, or start one to try with `deras dev`; --server names \
             another address"
        }
        Error::InvalidSubject { .. } | Error::NotCaptured { .. } => {
            "use a subject the stream captures; `deras stream describe` lists them"
        }
        Error::UnknownPartition { .. } => {
            "use a partition the stream has; `deras stream describe` lists them"
        }
        Error::OffsetOutOfRange { .. } => {
            "start inside that range, or use `--from earliest` or `--from latest`"
        }
        Error::WrongLastOffset { .. } => {
            "read what came since, and decide again; `deras stream describe` shows the next offset"
        }
        Error::MessageTooLarge { .. } => {
            "send a smaller record, or raise it with `deras stream alter STREAM --set \
             max_message_bytes=BYTES`"
        }
        Error::Protocol { .. } => {
            "check that the address is a Deras node of the same release line as this program"
        }
        _ => match error.code() {
            Some(ErrorCode::UNKNOWN_STREAM) => {
                "`deras stream list` shows the streams there are; `deras stream create` makes one"
            }
            Some(ErrorCode::STREAM_EXISTS) => {
                "pick another name, or change the stream with `deras stream alter`"
            }
            Some(ErrorCode::STREAM_FULL) => {
                "wait until records are done or removed, or raise `max_messages` or `max_bytes` \
                 with `deras stream alter`"
            }
            Some(ErrorCode::UNKNOWN_SUBSCRIPTION) => {
                "`deras subscription list STREAM` shows those there are; `deras subscription \
                 create` makes one, and `deras queue create` a queue"
            }
            Some(ErrorCode::SUBSCRIPTION_EXISTS) => {
                "pick another name, or change it with `deras subscription alter`"
            }
            Some(ErrorCode::SUBSCRIPTION_IN_USE) => {
                "stop the consumer it has, or use a subscription that several can share"
            }
            _ if error.is_retryable() => "try again; the node's log says more",
            _ => "correct the request, and run the command again",
        },
    };
    text.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every problem comes with something to do about it.
    #[test]
    fn a_fix_fits_its_problem() {
        let refused = |code| Error::Server {
            api: "Produce",
            code,
            message: "no".into(),
        };
        let too_large = Error::MessageTooLarge { len: 2, max: 1 };
        assert!(fix(&too_large).contains("max_message_bytes"));
        let other = Error::Protocol {
            address: "a:1".into(),
            message: "odd".into(),
        };
        assert!(fix(&other).contains("same release line"));
        assert!(fix(&refused(ErrorCode::STREAM_EXISTS)).contains("another name"));
        let late = Error::DeliveryTimeout {
            after: std::time::Duration::from_secs(1),
            last: Some(Box::new(refused(ErrorCode::STREAM_FULL))),
        };
        assert!(fix(&late).contains("max_messages"), "why it was late");
        let outrun = Error::WrongLastOffset {
            stream: "a".into(),
            partition: 0,
            last: None,
        };
        assert!(fix(&outrun).contains("read what came since"));
        for (code, says) in [
            (ErrorCode::UNKNOWN_SUBSCRIPTION, "deras queue create"),
            (ErrorCode::SUBSCRIPTION_EXISTS, "subscription alter"),
            (ErrorCode::SUBSCRIPTION_IN_USE, "stop the consumer"),
        ] {
            assert!(fix(&refused(code)).contains(says), "{code}");
        }
        assert!(fix(&refused(ErrorCode::UNKNOWN_STREAM)).contains("stream list"));
        assert!(fix(&refused(ErrorCode::STORAGE_FULL)).starts_with("try again"));
        assert!(fix(&refused(ErrorCode::INVALID_REQUEST)).starts_with("correct"));
    }
}
