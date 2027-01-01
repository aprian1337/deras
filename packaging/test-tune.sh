#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Runs `deras tune` in a container of its own and compares every file of the
# container before and after: a check changes nothing, `--apply` writes only
# its own files under /etc, and `--revert` leaves nothing of them behind.
#
# Usage: packaging/test-tune.sh path/to/deras [image]
#
# The program needs a libc at least as old as the image's.

set -euo pipefail

if [[ $# -lt 1 || ! -x $1 ]]; then
  echo "usage: $0 path/to/deras [image]" >&2
  exit 2
fi
binary=$(realpath "$1")
image=${2:-ubuntu:24.04}

docker run --rm -i --network none --volume "${binary}:/usr/bin/deras:ro" "${image}" bash -euo pipefail <<'IN'
fail() {
  echo "::error::$*" >&2
  exit 1
}
step() { printf '\n== %s\n' "$*"; }
# Every file with what it holds, its owner and its mode.
files() {
  find / -xdev \( -path /proc -o -path /sys -o -path /dev -o -path /tmp \) -prune -o \
    -printf '%p %y %m %U:%G %s %l ' \( -type f -exec sha256sum {} \; -o -printf '\n' \) | sort
}
as_nobody() { setpriv --reuid 65534 --regid 65534 --clear-groups "$@"; }

files >/tmp/before

step "A check needs no root and changes nothing"
as_nobody deras tune --data-dir /
as_nobody deras tune --data-dir / --output json | grep -q '^{"kind":"tune","schema":1,'
files | diff /tmp/before - || fail "deras tune changed files"

step "Applying needs root, and says so before it writes"
if as_nobody deras tune --apply --data-dir / 2>/tmp/error; then
  fail "deras tune --apply worked without root"
fi
cat /tmp/error
grep -q 'fix: .*sudo' /tmp/error || fail "the fix does not name sudo"
files | diff /tmp/before - || fail "a refused --apply changed files"

step "Root applies, twice with the same result"
# Whatever this machine has, there is something to write: the limit of open files.
ulimit -n 1024
deras tune --apply --data-dir / | tee /tmp/written
files >/tmp/applied
{ diff /tmp/before /tmp/applied || true; } | sed -n 's/^> \([^ ]*\) f .*/wrote \1/p' >/tmp/new
[[ -s /tmp/new ]] || fail "deras tune --apply wrote nothing"
diff <(sort /tmp/written) <(sort /tmp/new) || fail "it wrote other files than it said"
if grep -v '^wrote /etc/\(sysctl.d\|udev/rules.d\|security/limits.d\)/90-deras\.' /tmp/new; then
  fail "it wrote where it should not"
fi
sed 's/^wrote //' /tmp/new | xargs head -n 50
deras tune --apply --data-dir / >/dev/null
files | diff /tmp/applied - || fail "applying again changed files"

step "Reverting leaves nothing behind"
deras tune --revert
files | diff /tmp/before - || fail "deras tune --revert left something"
deras tune --revert
step "Every check passed"
IN
