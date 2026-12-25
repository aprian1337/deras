// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Where the servers are, as a URL names them.

use std::fmt;

/// The port a node listens on by default.
pub const DEFAULT_PORT: u16 = 7400;

/// The host and port of one server.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Address {
    /// A host name or an IP address, without brackets.
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl Address {
    pub(crate) fn with_port(&self, port: u16) -> Self {
        Self {
            host: self.host.clone(),
            port,
        }
    }
}

impl fmt::Display for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.host.contains(':') {
            write!(f, "[{}]:{}", self.host, self.port)
        } else {
            write!(f, "{}:{}", self.host, self.port)
        }
    }
}

/// Reads `deras://host:port,host:port`. The scheme and the ports may be left
/// out. The error completes "servers ...".
pub(crate) fn parse(url: &str) -> Result<Vec<Address>, String> {
    let list = match url.split_once("://") {
        None => url,
        Some(("deras", rest)) => rest,
        Some((scheme, _)) => {
            return Err(format!(
                "start with `{scheme}://`; use deras://host:port, the only scheme there is"
            ));
        }
    };
    let list = list.strip_suffix('/').unwrap_or(list);
    if list.is_empty() {
        return Err("name no server; use deras://host:port".into());
    }
    list.split(',').map(one).collect()
}

fn one(text: &str) -> Result<Address, String> {
    let text = text.trim();
    let bad = || format!("contain `{text}`; use host:port, [ipv6]:port, or a host alone");
    let (host, port) = if let Some(rest) = text.strip_prefix('[') {
        let (host, rest) = rest.split_once(']').ok_or_else(bad)?;
        match rest.strip_prefix(':') {
            Some(port) => (host, Some(port)),
            None if rest.is_empty() => (host, None),
            None => return Err(bad()),
        }
    } else {
        match text.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (text, None),
        }
    };
    let port = match port {
        None => DEFAULT_PORT,
        Some(port) => port.parse().ok().filter(|&p| p != 0).ok_or_else(bad)?,
    };
    let is_name = |c: char| !c.is_whitespace() && !c.is_control() && !"/@?#[]".contains(c);
    if host.is_empty() || !host.chars().all(is_name) {
        return Err(bad());
    }
    Ok(Address {
        host: host.to_owned(),
        port,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shown(url: &str) -> Vec<String> {
        parse(url)
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn reads_one_server_or_several() {
        assert_eq!(shown("deras://localhost:7070"), ["localhost:7070"]);
        assert_eq!(shown("deras://a:1,b:2/"), ["a:1", "b:2"]);
        assert_eq!(
            shown("broker-1, broker-2:9"),
            ["broker-1:7400", "broker-2:9"]
        );
        assert_eq!(
            shown("deras://[::1]:7400,[fe80::1]"),
            ["[::1]:7400", "[fe80::1]:7400"]
        );
        assert_eq!(parse("[::1]:5").unwrap()[0].host, "::1");
    }

    #[test]
    fn refuses_what_is_not_an_address() {
        for url in [
            "",
            "deras://",
            "http://a:1",
            "a:0",
            "a:99999",
            "a:b",
            ":1",
            "a,,b",
            "[::1",
            "[::1]x",
            "::1",
            "a b",
            "user@host",
            "host/path",
        ] {
            assert!(parse(url).is_err(), "{url}");
        }
        assert_eq!(
            parse("kafka://a").unwrap_err(),
            "start with `kafka://`; use deras://host:port, the only scheme there is"
        );
        assert_eq!(
            parse("deras://a:x").unwrap_err(),
            "contain `a:x`; use host:port, [ipv6]:port, or a host alone"
        );
    }
}
