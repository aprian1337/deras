#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0
#
# Runs every fuzz target for a short time and checks each crash before it is reported.
#
#   fuzz-smoke.sh LOG_DIR SECONDS [BASE_SHA]
#
# Every target runs, even after one crashes, and each writes LOG_DIR/<target>.log. The seed
# comes from the commit, so a re-run of the same commit fuzzes the same way. Each crashing
# input is then run again on this commit (does it crash every time?) and, with BASE_SHA, on
# the base branch (was the bug already there?). The answers go to LOG_DIR/reproduced.tsv as
# "<input name> <yes|no> <yes|no|unknown>", which collect.py turns into findings. The exit
# code is always 0 unless the tooling itself breaks: the findings decide the verdict.
set -euo pipefail

log_dir="$1"
seconds="$2"
base_sha="${3:-}"
toolchain="${NIGHTLY:-nightly}"
# The prebuilt cargo-fuzz is a musl binary and would default to the musl target, which the
# address sanitizer cannot use; build for the runner's glibc target instead.
target_triple="x86_64-unknown-linux-gnu"
sha="${GITHUB_SHA:-$(git rev-parse HEAD)}"
seed=$((16#${sha:0:7}))

mkdir -p "${log_dir}"
: > "${log_dir}/reproduced.tsv"

crashes() {
  find "fuzz/artifacts/$1" -maxdepth 1 -type f \( -name 'crash-*' -o -name 'oom-*' -o -name 'timeout-*' \) 2>/dev/null | sort
}

# Runs one input against a build in the current directory: "yes" if it fails again.
replays() {
  if timeout 120 cargo "+${toolchain}" fuzz run --target "${target_triple}" "$1" "$2" -- -runs=1 -timeout=10 > /dev/null 2>&1; then
    echo no
  else
    echo yes
  fi
}

mapfile -t targets < <(cargo "+${toolchain}" fuzz list)
for target in "${targets[@]}"; do
  echo "::group::Fuzz ${target} for ${seconds}s (seed ${seed})"
  cargo "+${toolchain}" fuzz run --target "${target_triple}" "${target}" -- \
    -max_total_time="${seconds}" -seed="${seed}" -timeout=10 2>&1 | tee "${log_dir}/${target}.log" || true
  echo "::endgroup::"
done

base_ready=""
for target in "${targets[@]}"; do
  while IFS= read -r input; do
    [ -n "${input}" ] || continue
    name="$(basename "${input}")"
    input_path="$(realpath "${input}")"
    on_head="$(replays "${target}" "${input}")"
    on_base="unknown"
    if [ -n "${base_sha}" ]; then
      if [ -z "${base_ready}" ]; then
        git fetch --no-tags --depth=1 origin "${base_sha}" > /dev/null 2>&1 || true
        git worktree add --detach "${RUNNER_TEMP:-/tmp}/fuzz-base" "${base_sha}" > /dev/null 2>&1 && base_ready=yes || base_ready=no
      fi
      if [ "${base_ready}" = yes ] && (cd "${RUNNER_TEMP:-/tmp}/fuzz-base" && cargo "+${toolchain}" fuzz list | grep -qx "${target}"); then
        on_base="$(cd "${RUNNER_TEMP:-/tmp}/fuzz-base" && replays "${target}" "${input_path}")"
      fi
    fi
    echo "${target}/${name}: crashes again on this commit: ${on_head}; on the base branch: ${on_base}"
    printf '%s\t%s\t%s\n' "${name}" "${on_head}" "${on_base}" >> "${log_dir}/reproduced.tsv"
  done < <(crashes "${target}")
done
