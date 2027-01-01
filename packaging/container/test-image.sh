#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Runs an image with the compose file: it starts healthy on io_uring, writes
# and reads, keeps its records when the container is replaced, and holds to
# the sandbox. Without the seccomp profile it runs on the polling driver and
# says so.
#
# Usage: packaging/container/test-image.sh IMAGE

set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 IMAGE" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
export DERAS_IMAGE=$1
project=deras-image-test-$$
work=$(mktemp -d)
compose() { docker compose --project-name "${project}" --file "${here}/compose.yaml" "$@"; }
deras() { compose exec -T deras deras "$@"; }
on_exit() {
  local status=$?
  if [[ ${status} -ne 0 ]]; then
    compose logs >&2 || true
  fi
  compose down --volumes --timeout 20 >"${work}/down" 2>&1 || cat "${work}/down" >&2
  docker rm --force "${project}-default" >/dev/null 2>&1 || true
  rm -rf "${work}"
}
trap on_exit EXIT
step() { printf '\n== %s\n' "$*"; }
fail() {
  echo "::error::$*" >&2
  exit 1
}

step "starts healthy, on io_uring"
compose up --detach --wait --wait-timeout 60 --quiet-pull
compose logs >"${work}/log"
grep -q 'driver io_uring' "${work}/log" || fail "the shipped seccomp profile does not give the node io_uring"
if grep -q warning "${work}/log"; then
  fail "the node warns about something in its own image"
fi

step "writes and reads"
deras stream create orders
echo '{"id":7}' | deras produce orders
[[ $(deras consume orders --quiet) == '{"id":7}' ]] || fail "the record did not come back"

step "holds to the sandbox"
container=$(compose ps --quiet deras)
[[ $(docker inspect --format '{{.Config.User}}' "${container}") == 65532:65532 ]] || fail "it runs as root"
[[ $(docker inspect --format '{{.HostConfig.ReadonlyRootfs}}' "${container}") == true ]] || fail "its files can be written to"

step "stops cleanly and keeps the records"
compose stop --timeout 30
[[ $(docker inspect --format '{{.State.ExitCode}}' "${container}") == 0 ]] || fail "it did not drain on SIGTERM"
compose up --detach --wait --wait-timeout 60 --force-recreate
[[ $(deras consume orders --quiet) == '{"id":7}' ]] || fail "the record is gone"

step "falls back to polling with Docker's own profile, and says so"
docker run --detach --name "${project}-default" --read-only --cap-drop ALL "${DERAS_IMAGE}" >/dev/null
for _ in $(seq 100); do
  docker logs "${project}-default" >"${work}/default" 2>&1
  if grep -q '\] ready' "${work}/default"; then
    break
  fi
  sleep 0.1
done
cat "${work}/default"
grep -q 'driver polling' "${work}/default" || fail "the default profile allows io_uring; the shipped one is not needed"
grep -q 'warning: io_uring is not allowed here' "${work}/default" || fail "the node does not say why it is slower"
docker exec "${project}-default" deras stream list
