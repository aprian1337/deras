// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

#![doc = include_str!("../README.md")]

use std::borrow::Cow;

use testcontainers::core::error::Result;
use testcontainers::core::{ContainerPort, ImageSelection, WaitFor};
use testcontainers::{ContainerAsync, Image};

/// The image, without its tag.
pub const NAME: &str = "ghcr.io/aprian1337/deras";
/// The port clients connect to, inside the container. It is a random one on
/// the host; [`url`] looks it up.
pub const PORT: ContainerPort = ContainerPort::Tcp(7400);

/// The Deras image, as Testcontainers starts it.
///
/// It runs the release this crate has the version of, with one shard, which
/// is enough for a test and leaves the other cores to it. What
/// Testcontainers can set on any image, such as another tag, a volume or a
/// `DERAS_*` environment variable, is set the same way here:
///
/// ```no_run
/// use deras_testcontainers::Deras;
/// use testcontainers::ImageExt;
/// use testcontainers::runners::AsyncRunner;
///
/// # async fn start() -> Result<(), Box<dyn std::error::Error>> {
/// let broker = Deras
///     .with_tag("latest")
///     .with_env_var("DERAS_RUNTIME_SHARDS", "2")
///     .start()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct Deras;

impl Image for Deras {
    fn name(&self) -> &str {
        NAME
    }

    fn image_selection(&self) -> ImageSelection {
        ImageSelection::from_tag(env!("CARGO_PKG_VERSION"))
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        // The last line the node logs before it serves.
        vec![WaitFor::message_on_stderr("[main] ready")]
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        [
            // Loopback, the default, cannot be reached from outside.
            ("DERAS_LISTEN_NATIVE", "0.0.0.0:7400"),
            ("DERAS_RUNTIME_SHARDS", "1"),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &[PORT]
    }
}

/// The address of a running container, for `Client::connect`.
///
/// # Errors
///
/// If Docker cannot say where the container's port is.
pub async fn url(broker: &ContainerAsync<Deras>) -> Result<String> {
    let host = broker.get_host().await?;
    let port = broker.get_host_port_ipv4(PORT).await?;
    Ok(format!("deras://{host}:{port}"))
}
