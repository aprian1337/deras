// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The service manager notification protocol of `sd_notify(3)`, in pure Rust:
//! one datagram per message on the socket named by `NOTIFY_SOCKET`.
//!
//! The node tells systemd when it is ready, that it is still alive (the
//! watchdog), and when a drain starts (PLAN 5.16). Outside systemd the
//! variable is unset and nothing is sent.

use std::ffi::OsStr;
use std::io;

/// The variable that names the socket.
pub(crate) const SOCKET_VAR: &str = "NOTIFY_SOCKET";

/// A connection to the service manager's notification socket.
#[derive(Debug)]
pub(crate) struct Notifier {
    #[cfg(unix)]
    socket: std::os::unix::net::UnixDatagram,
    #[cfg(unix)]
    addr: std::os::unix::net::SocketAddr,
}

impl Notifier {
    /// The notifier for the socket named by `value`, the value of
    /// [`SOCKET_VAR`]: `None` when it is unset or empty, an error message when
    /// it names a socket this process cannot use.
    pub(crate) fn from_env(value: Option<&OsStr>) -> Result<Option<Self>, String> {
        let Some(value) = value.filter(|v| !v.is_empty()) else {
            return Ok(None);
        };
        Self::open(value).map(Some)
    }

    #[cfg(unix)]
    fn open(value: &OsStr) -> Result<Self, String> {
        use std::os::unix::ffi::OsStrExt as _;
        use std::os::unix::net::{SocketAddr, UnixDatagram};

        let shown = value.display();
        let bytes = value.as_bytes();
        let addr = match bytes.first() {
            Some(b'/') => SocketAddr::from_pathname(value)
                .map_err(|e| format!("{SOCKET_VAR} `{shown}` is not a usable socket path: {e}"))?,
            Some(b'@') => abstract_addr(&bytes[1..])
                .map_err(|e| format!("{SOCKET_VAR} `{shown}` is not a usable socket name: {e}"))?,
            _ => {
                return Err(format!(
                    "{SOCKET_VAR} `{shown}` is neither an absolute path nor an abstract socket \
                     name starting with `@`"
                ));
            }
        };
        let socket = UnixDatagram::unbound()
            .map_err(|e| format!("cannot open a socket for {SOCKET_VAR}: {e}"))?;
        Ok(Self { socket, addr })
    }

    #[cfg(not(unix))]
    fn open(value: &OsStr) -> Result<Self, String> {
        Err(format!(
            "{SOCKET_VAR} `{}` is set, but notifications need Unix sockets",
            value.display()
        ))
    }

    /// Sends `message`, one or more `KEY=VALUE` lines, as one datagram.
    pub(crate) fn send(&self, message: &str) -> io::Result<()> {
        #[cfg(unix)]
        {
            let sent = self.socket.send_to_addr(message.as_bytes(), &self.addr)?;
            if sent != message.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!("sent {sent} of {} bytes", message.len()),
                ));
            }
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = message;
            Err(io::Error::from(io::ErrorKind::Unsupported))
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn abstract_addr(name: &[u8]) -> io::Result<std::os::unix::net::SocketAddr> {
    #[cfg(target_os = "android")]
    use std::os::android::net::SocketAddrExt as _;
    #[cfg(target_os = "linux")]
    use std::os::linux::net::SocketAddrExt as _;
    std::os::unix::net::SocketAddr::from_abstract_name(name)
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn abstract_addr(_name: &[u8]) -> io::Result<std::os::unix::net::SocketAddr> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "abstract sockets exist only on Linux",
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::net::UnixDatagram;
    use std::path::PathBuf;

    fn socket_path(name: &str) -> PathBuf {
        // Short, so it fits in sun_path on every Unix.
        let path = PathBuf::from("/tmp").join(format!("deras-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[expect(
        clippy::unwrap_used,
        reason = "test helper outside #[test]; a failure should stop the test"
    )]
    fn received(socket: &UnixDatagram) -> String {
        let mut buf = [0; 512];
        let n = socket.recv(&mut buf).unwrap();
        String::from_utf8(buf[..n].to_vec()).unwrap()
    }

    #[test]
    fn unset_or_empty_means_no_service_manager() {
        assert!(Notifier::from_env(None).unwrap().is_none());
        assert!(Notifier::from_env(Some(OsStr::new(""))).unwrap().is_none());
    }

    #[test]
    fn rejects_what_is_not_a_socket_address() {
        for value in ["run/notify", "vsock:2:1234", "~/notify"] {
            let error = Notifier::from_env(Some(OsStr::new(value))).unwrap_err();
            assert!(
                error.contains("neither an absolute path"),
                "{value}: {error}"
            );
            assert!(error.contains(value), "{value}: {error}");
        }
        let long = format!("/{}", "x".repeat(200));
        let error = Notifier::from_env(Some(OsStr::new(&long))).unwrap_err();
        assert!(error.contains("not a usable socket path"), "{error}");
    }

    #[test]
    fn sends_each_message_as_one_datagram_to_a_path() {
        let path = socket_path("notify-path");
        let receiver = UnixDatagram::bind(&path).unwrap();
        let notifier = Notifier::from_env(Some(path.as_os_str())).unwrap().unwrap();
        notifier.send("READY=1\nSTATUS=serving").unwrap();
        notifier.send("WATCHDOG=1").unwrap();
        assert_eq!(received(&receiver), "READY=1\nSTATUS=serving");
        assert_eq!(received(&receiver), "WATCHDOG=1");
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn a_missing_socket_is_an_error_when_sending() {
        let path = socket_path("notify-missing");
        let notifier = Notifier::from_env(Some(path.as_os_str())).unwrap().unwrap();
        assert!(notifier.send("READY=1").is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sends_to_an_abstract_socket() {
        use std::os::linux::net::SocketAddrExt as _;
        use std::os::unix::net::SocketAddr;

        let name = format!("deras-notify-test-{}", std::process::id());
        let addr = SocketAddr::from_abstract_name(name.as_bytes()).unwrap();
        let receiver = UnixDatagram::bind_addr(&addr).unwrap();
        let value = format!("@{name}");
        let notifier = Notifier::from_env(Some(OsStr::new(&value)))
            .unwrap()
            .unwrap();
        notifier.send("STOPPING=1").unwrap();
        assert_eq!(received(&receiver), "STOPPING=1");
    }
}
