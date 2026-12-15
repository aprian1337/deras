// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The native protocol listeners of a node, bound on the main thread before
//! the shards start (ADR 0007, "Shard routing").
//!
//! Every shard accepts on the shared port, which the kernel balances across
//! them with `SO_REUSEPORT`, so a client that knows nothing of shards still
//! reaches one. Each shard also has a port of its own, the shared port plus
//! one plus its index, so a shard-aware client can reach the shard that
//! owns a partition directly. Binding everything up front means a port
//! already in use stops the node before any shard starts, and port 0 gives
//! every shard the same shared port.

use std::io;
use std::net::{SocketAddr, TcpListener};

use deras_io::compio::bind_std;

/// The listeners of one shard.
#[derive(Debug)]
pub(crate) struct Listeners {
    /// The shared port, on every shard where the platform can share it and
    /// on shard 0 otherwise.
    pub(crate) shared: Option<TcpListener>,
    /// The shard's own port.
    pub(crate) own: TcpListener,
}

/// Every listener of the node.
#[derive(Debug)]
pub(crate) struct Bound {
    /// The address of the shared port, with the port the system chose if
    /// the configuration asked for port 0.
    pub(crate) shared: SocketAddr,
    /// Whether every shard accepts on the shared port, or only shard 0.
    pub(crate) balanced: bool,
    /// Each shard's own port, in shard order.
    pub(crate) ports: Vec<u16>,
    /// The listeners, in shard order.
    pub(crate) shards: Vec<Listeners>,
}

impl Bound {
    /// The log line that says where clients connect.
    pub(crate) fn describe(&self) -> String {
        describe(self.shared, self.balanced, &self.ports)
    }
}

fn describe(shared: SocketAddr, balanced: bool, ports: &[u16]) -> String {
    // Configured ports run in order; ports the system chose may not.
    let in_order = ports.windows(2).all(|w| w[0].checked_add(1) == Some(w[1]));
    let ports = match ports {
        [port] => format!("shard port {port}"),
        [first, .., last] if in_order => format!("shard ports {first} to {last}"),
        ports => {
            let list: Vec<String> = ports.iter().map(u16::to_string).collect();
            format!("shard ports {}", list.join(", "))
        }
    };
    let balance = if balanced {
        ""
    } else {
        "; only shard 0 accepts on the shared port, since this platform cannot share one"
    };
    format!("native protocol on {shared}, {ports}{balance}")
}

/// Binds the shared port at `addr` and one port per shard. Port 0 picks a
/// free shared port and a free port for each shard.
pub(crate) fn bind(addr: SocketAddr, shards: usize) -> Result<Bound, String> {
    let cannot = |addr: SocketAddr, e: io::Error| {
        let hint = match e.kind() {
            io::ErrorKind::AddrInUse => {
                "; another process uses it: stop it or choose another port with --listen"
            }
            io::ErrorKind::PermissionDenied => "; ports below 1024 need privileges",
            _ => "",
        };
        format!("cannot listen on {addr}: {e}{hint}")
    };
    let (first, balanced) = match bind_std(addr, true) {
        Ok(listener) => (listener, true),
        Err(e) if e.kind() == io::ErrorKind::Unsupported => {
            (bind_std(addr, false).map_err(|e| cannot(addr, e))?, false)
        }
        Err(e) => return Err(cannot(addr, e)),
    };
    let shared = first.local_addr().map_err(|e| cannot(addr, e))?;
    let mut first = Some(first);
    let mut bound = Bound {
        shared,
        balanced,
        ports: Vec::with_capacity(shards),
        shards: Vec::with_capacity(shards),
    };
    for index in 0..shards {
        let shared_listener = match first.take() {
            Some(listener) => Some(listener),
            None if balanced => Some(bind_std(shared, true).map_err(|e| cannot(shared, e))?),
            None => None,
        };
        let own_addr = own_port(addr, index);
        let own = bind_std(own_addr, false).map_err(|e| cannot(own_addr, e))?;
        let port = own.local_addr().map_err(|e| cannot(own_addr, e))?.port();
        bound.ports.push(port);
        bound.shards.push(Listeners {
            shared: shared_listener,
            own,
        });
    }
    Ok(bound)
}

/// The address of shard `index`'s own port: the configured port plus one
/// plus the index, or port 0 to let the system choose. Loading the
/// configuration checked that every such port exists.
fn own_port(mut addr: SocketAddr, index: usize) -> SocketAddr {
    if addr.port() != 0 {
        let port = usize::from(addr.port()) + 1 + index;
        addr.set_port(u16::try_from(port).unwrap_or(u16::MAX));
    }
    addr
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_ports_follow_the_shared_port() {
        let addr: SocketAddr = "127.0.0.1:7400".parse().unwrap();
        assert_eq!(own_port(addr, 0).port(), 7401);
        assert_eq!(own_port(addr, 3).port(), 7404);
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        assert_eq!(own_port(any, 3).port(), 0);
    }

    #[test]
    fn port_zero_gives_every_shard_one_shared_port_and_its_own() {
        let bound = bind("127.0.0.1:0".parse().unwrap(), 3).unwrap();
        assert_ne!(bound.shared.port(), 0);
        assert_eq!(bound.shards.len(), 3);
        assert_eq!(bound.ports.len(), 3);
        for (listeners, port) in bound.shards.iter().zip(&bound.ports) {
            assert_eq!(listeners.own.local_addr().unwrap().port(), *port);
            assert_ne!(*port, bound.shared.port());
            if let Some(shared) = &listeners.shared {
                assert_eq!(shared.local_addr().unwrap(), bound.shared);
            }
        }
        assert!(bound.shards[0].shared.is_some());
        assert_eq!(
            bound.shards.iter().filter(|l| l.shared.is_some()).count(),
            if bound.balanced { 3 } else { 1 }
        );
    }

    #[test]
    fn the_log_line_names_every_port() {
        let shared: SocketAddr = "127.0.0.1:7400".parse().unwrap();
        assert_eq!(
            describe(shared, true, &[7401]),
            "native protocol on 127.0.0.1:7400, shard port 7401"
        );
        assert_eq!(
            describe(shared, true, &[7401, 7402, 7403]),
            "native protocol on 127.0.0.1:7400, shard ports 7401 to 7403"
        );
        // Ports the system chose run in any order.
        assert_eq!(
            describe(shared, true, &[41000, 39000, 39001]),
            "native protocol on 127.0.0.1:7400, shard ports 41000, 39000, 39001"
        );
        assert_eq!(
            describe(shared, true, &[65535, 0]),
            "native protocol on 127.0.0.1:7400, shard ports 65535, 0"
        );
        assert_eq!(
            describe(shared, false, &[7401, 7402]),
            "native protocol on 127.0.0.1:7400, shard ports 7401 to 7402; only shard 0 \
             accepts on the shared port, since this platform cannot share one"
        );
    }

    #[test]
    fn a_port_in_use_is_named_with_a_fix() {
        let taken = TcpListener::bind("127.0.0.1:0").unwrap();
        let error = bind(taken.local_addr().unwrap(), 1).unwrap_err();
        assert!(
            error.starts_with(&format!("cannot listen on {}", taken.local_addr().unwrap())),
            "{error}"
        );
        assert!(
            error.ends_with("choose another port with --listen"),
            "{error}"
        );
    }
}
