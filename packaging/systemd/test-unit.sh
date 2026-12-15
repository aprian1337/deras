#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Installs deras.service on this machine's systemd and checks it end to end:
# the sandbox score, readiness, the sandbox in force, a restart after a crash,
# the watchdog, no restart loop on a bad configuration, and a clean stop.
#
# It changes the machine (a user, files under /etc and /usr, a running service),
# so it runs as root on a disposable machine only: CI's runner.
#
# Usage: sudo packaging/systemd/test-unit.sh path/to/deras-server

set -euo pipefail

if [[ $# -ne 1 || ! -x $1 ]]; then
  echo "usage: $0 path/to/deras-server" >&2
  exit 2
fi
if [[ ${EUID} -ne 0 ]]; then
  echo "$0 installs a system service and must run as root" >&2
  exit 2
fi

binary=$1
here=$(cd "$(dirname "$0")" && pwd)
unit=deras.service
dropins=/etc/systemd/system/${unit}.d
# Exposure above this fails (PLAN 5.16). systemd-analyze counts in tenths.
max_exposure=2.0
port=7400
started=$(date +%s)

on_exit() {
  local status=$?
  if [[ ${status} -ne 0 ]]; then
    echo "::group::systemctl status ${unit}"
    systemctl status --no-pager "${unit}" || true
    echo "::endgroup::"
    echo "::group::journal of ${unit}"
    journalctl --no-pager -u "${unit}" --since "@${started}" || true
    echo "::endgroup::"
    echo "FAILED: see the status and the journal above" >&2
  fi
}
trap on_exit EXIT

step() { printf '\n== %s\n' "$*"; }
fail() {
  echo "::error::$*" >&2
  exit 1
}
prop() { systemctl show --property="$1" --value "${unit}"; }

# Runs the remaining arguments until they succeed, for at most $1 seconds.
wait_until() {
  local deadline=$(($(date +%s) + $1))
  shift
  until "$@"; do
    if (($(date +%s) >= deadline)); then
      fail "timed out waiting for: $*"
    fi
    sleep 0.2
  done
}

# Whether systemd logged $1 about the unit during this test. grep reads all
# of its input rather than quit at the first match (-q), which under pipefail
# would fail the pipeline when journalctl gets SIGPIPE.
journal_has() { journalctl --no-pager -u "${unit}" --since "@${started}" -o cat | grep -F -- "$1" >/dev/null; }
# Whether the node logged $2 during the run with invocation ID $1.
run_logged() { journalctl --no-pager "_SYSTEMD_INVOCATION_ID=$1" -o cat | grep -F -- "$2" >/dev/null; }
is_state() { [[ $(prop ActiveState) == "$1" ]]; }
restarted_from() { is_state active && [[ $(prop MainPID) != "$1" && $(prop MainPID) != 0 ]]; }

# Sends `ping` to shard 0 and expects `pong`.
ping_node() {
  local reply
  exec 3<>"/dev/tcp/127.0.0.1/${port}"
  printf 'ping\n' >&3
  IFS= read -r -t 5 reply <&3
  exec 3<&-
  [[ ${reply} == pong ]] || fail "shard 0 answered '${reply}' instead of 'pong'"
}

dropin() {
  mkdir -p "${dropins}"
  printf '[Service]\n%s\n' "$2" >"${dropins}/$1.conf"
  systemctl daemon-reload
}

step "Score the sandbox (must be ${max_exposure} or lower)"
threshold=$(awk -v max="${max_exposure}" 'BEGIN { printf "%d", max * 10 }')
systemd-analyze security --offline=true --threshold="${threshold}" --no-pager "${here}/${unit}"

step "Install the binary, the user, the unit, and a configuration"
install -m 0755 "${binary}" /usr/bin/deras-server
install -D -m 0644 "${here}/deras.sysusers" /usr/lib/sysusers.d/deras.conf
systemd-sysusers deras.conf
install -m 0644 "${here}/${unit}" "/etc/systemd/system/${unit}"
install -d -m 0755 /etc/deras
# The shard count stays "auto", so sizing from the CPUs runs inside the sandbox.
cat >/etc/deras/deras.toml <<EOF
[listen]
native = "127.0.0.1:${port}"
EOF
systemd-analyze verify "/etc/systemd/system/${unit}"
systemctl daemon-reload

step "Start: systemctl returns once the node sent READY=1"
timeout 60 systemctl start "${unit}"
is_state active || fail "${unit} is $(prop ActiveState) after start"
[[ $(prop StatusText) =~ ^serving\ on\ [0-9]+\ shards$ ]] || fail "status text is '$(prop StatusText)'"
run=$(prop InvocationID)
# "ready" is logged after every shard's line, so these are all in the journal.
wait_until 10 run_logged "${run}" "[main] ready"
run_logged "${run}" "systemd watchdog every 30000 ms" || fail "the node did not see the watchdog"
ping_node
pid=$(prop MainPID)
journalctl --no-pager "_SYSTEMD_INVOCATION_ID=${run}" -o cat | grep -F "listening on" || true
# The system call filter lets io_uring through, so no shard falls back to polling.
if run_logged "${run}" "driver polling"; then
  fail "a shard fell back to the polling driver under the unit"
fi
run_logged "${run}" "driver io_uring" || fail "no shard reported the io_uring driver"

step "The sandbox is in force"
[[ $(ps -o user= -p "${pid}") == deras ]] || fail "the node runs as $(ps -o user= -p "${pid}")"
grep -qx $'NoNewPrivs:\t1' "/proc/${pid}/status" || fail "no_new_privs is not set"
grep -qx $'CapEff:\t0000000000000000' "/proc/${pid}/status" || fail "the node has capabilities"
grep -qx $'Seccomp:\t2' "/proc/${pid}/status" || fail "no seccomp filter"
[[ $(stat -c '%U %a' /var/lib/deras) == "deras 700" ]] || fail "data directory is $(stat -c '%U %a' /var/lib/deras)"
[[ -d /var/lib/deras/crashes ]] || fail "the node did not use /var/lib/deras"

step "A crash is followed by a restart"
restarts=$(prop NRestarts)
kill -KILL "${pid}"
wait_until 30 restarted_from "${pid}"
[[ $(prop NRestarts) -eq $((restarts + 1)) ]] || fail "NRestarts is $(prop NRestarts), expected $((restarts + 1))"
ping_node

step "The watchdog: pings keep a healthy node up, a frozen node is restarted"
dropin watchdog $'WatchdogSec=2s\nTimeoutAbortSec=5s'
systemctl restart "${unit}"
pid=$(prop MainPID)
# Three intervals: without pings, systemd would have killed it by now.
sleep 6
if [[ $(prop MainPID) != "${pid}" ]] || ! is_state active; then
  fail "a healthy node was restarted"
fi
restarts=$(prop NRestarts)
kill -STOP "${pid}"
wait_until 30 restarted_from "${pid}"
[[ $(prop NRestarts) -eq $((restarts + 1)) ]] || fail "NRestarts is $(prop NRestarts) after the watchdog"
wait_until 10 journal_has "Watchdog timeout"
ping_node
rm "${dropins}/watchdog.conf"
systemctl daemon-reload

step "An invalid configuration exits 78 and is not restarted"
dropin invalid 'Environment=DERAS_RUNTIME_SHARDS=0'
if timeout 60 systemctl restart "${unit}"; then
  fail "the node started with runtime.shards = 0"
fi
wait_until 10 is_state failed
[[ $(prop ExecMainStatus) == 78 ]] || fail "exit status is $(prop ExecMainStatus), expected 78"
# A manual restart resets NRestarts, so count from the failure itself.
run=$(prop InvocationID)
restarts=$(prop NRestarts)
# Longer than RestartSec, so a restart would have happened.
sleep 4
is_state failed || fail "${unit} is $(prop ActiveState); a bad configuration was restarted"
[[ $(prop NRestarts) == "${restarts}" && $(prop InvocationID) == "${run}" ]] ||
  fail "a bad configuration was restarted"
wait_until 10 run_logged "${run}" "the configuration is invalid"
rm "${dropins}/invalid.conf"
systemctl daemon-reload
systemctl reset-failed "${unit}"

step "SIGTERM drains and stops cleanly"
timeout 60 systemctl start "${unit}"
run=$(prop InvocationID)
ping_node
timeout 60 systemctl stop "${unit}"
[[ $(prop Result) == success ]] || fail "result is $(prop Result)"
[[ $(prop ExecMainStatus) == 0 ]] || fail "exit status is $(prop ExecMainStatus)"
wait_until 10 run_logged "${run}" "SIGTERM received"
wait_until 10 run_logged "${run}" "[main] stopped"

step "Every check passed"
