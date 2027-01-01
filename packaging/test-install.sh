#!/bin/sh
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# What packaging/test-packages.sh runs in a clean container of each
# distribution: installs the older version from the repository, writes to a
# node, upgrades, reads it back, and removes the package. Signatures are
# checked throughout, and a repository signed by somebody else is refused.
#
# Usage: test-install.sh OLD NEW, with the repository files in /setup

set -eu
old=$1
new=$2

step() { printf '\n== %s\n' "$*"; }
fail() {
  echo "FAILED: $*" >&2
  exit 1
}

# Only the Deras repository is asked, but for what the distribution's own
# image leaves out.
if command -v apt-get >/dev/null; then
  export DEBIAN_FRONTEND=noninteractive
  if ! command -v systemd-sysusers >/dev/null; then
    apt-get update -qq
    apt-get install -y -qq --no-install-recommends systemd >/dev/null
  fi
  packages=apt
  apt() {
    apt-get -y -qq -o Dir::Etc::SourceList=/dev/null -o Dir::Etc::SourceParts=/tmp/sources "$@"
  }
  mkdir /tmp/sources
  cp /setup/deras.sources /tmp/sources/
  trust() { install -D -m 644 "$1" /etc/apt/keyrings/deras.asc; }
  refresh() { apt update -o APT::Update::Error-Mode=any; }
  install_version() { apt install "deras=$1-1"; }
  upgrade() { apt install --only-upgrade deras; }
  remove() { apt remove deras; }
  installed() { dpkg-query -W -f '${Version}' deras; }
else
  if ! command -v systemd-sysusers >/dev/null; then
    dnf install -y -q systemd >/dev/null
  fi
  packages=dnf
  trust() {
    # The repository file names the key; this is the answer to its question.
    sed "s#^gpgkey=.*#gpgkey=file://$1#" /setup/deras.repo >/etc/yum.repos.d/deras.repo
  }
  refresh() { dnf makecache -y -q --refresh --repo deras; }
  install_version() { dnf install -y -q --repo deras "deras-$1"; }
  upgrade() { dnf upgrade -y -q --refresh --repo deras deras; }
  remove() { dnf remove -y -q deras; }
  installed() { rpm -q --queryformat '%{VERSION}-%{RELEASE}' deras; }
fi

step "a repository signed by somebody else is refused"
trust /setup/other.asc
refresh || true
if install_version "${old}"; then
  fail "${packages} installed from a repository that the trusted key did not sign"
fi

trust /setup/deras.asc
refresh

step "install ${old}"
install_version "${old}"
[ "$(installed)" = "${old}-1" ] || fail "$(installed) is installed"
deras version
[ "$(id -u deras)" -lt 1000 ] || fail "deras is not a system user"
[ -f /usr/lib/systemd/system/deras.service ] || fail "there is no unit"
deras config validate --config /etc/deras/deras.toml
if [ "${packages}" = dnf ]; then
  rpm -V deras
fi

# The unit runs in packaging/systemd/test-unit.sh; a container has no systemd,
# so this starts the node the way the unit does.
run() {
  DERAS_DATA_DIR=/var/lib/deras chroot --userspec=deras:deras / \
    /usr/bin/deras start --config /etc/deras/deras.toml 2>/tmp/node.log &
  node=$!
  for _ in $(seq 100); do
    if grep -q '\] ready' /tmp/node.log; then
      return
    fi
    sleep 0.1
  done
  cat /tmp/node.log
  fail "the node did not start"
}
stop() {
  kill "${node}"
  wait "${node}" || fail "the node did not stop cleanly"
}

step "write to a node"
install -d -o deras -g deras -m 700 /var/lib/deras
run
deras stream create orders
echo '{"before":"the upgrade"}' | deras produce orders
stop

step "upgrade to ${new}"
echo '# kept' >>/etc/deras/deras.toml
upgrade
[ "$(installed)" = "${new}-1" ] || fail "$(installed) is installed"
grep -q '^# kept' /etc/deras/deras.toml || fail "the upgrade replaced the configuration"

step "the node still has the record"
run
deras consume orders -n 1 | tee /tmp/read
grep -q 'the upgrade' /tmp/read || fail "the record is gone"
stop

step "remove"
remove
[ ! -e /usr/bin/deras ] || fail "the program is still there"
[ -n "$(ls /var/lib/deras)" ] || fail "removal deleted the streams"
if [ "${packages}" = apt ]; then
  apt purge deras
  [ ! -e /etc/deras/deras.toml ] || fail "purge left the configuration"
  [ -n "$(ls /var/lib/deras)" ] || fail "purge deleted the streams"
fi
