#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Prepares a Linux machine for the crash tests (crates/deras-crash, issue #121): builds LazyFS
# and mounts a fresh file system of the given kind on a loop device, owned by the caller.
#
#   .github/scripts/crash-setup.sh ext4|xfs MOUNT_POINT LAZYFS_DIR
#
# LazyFS is a test tool, built from source here and never shipped (PLAN 6.3). It comes from
# its main branch at a fixed commit: torn writes on command (`lazyfs::torn-op`), which the
# power-loss runs need, came after its last release, 0.3.1. Move the commit forward on
# purpose, in a pull request of its own. Needs sudo, for the packages and the mount.
set -euo pipefail

LAZYFS_REPOSITORY=https://github.com/dsrhaslab/lazyfs.git
LAZYFS_COMMIT=3edad01aa936b81fed9bd64e47e725fc5ef6c977

if [ "$#" -ne 3 ]; then
  echo "usage: $0 ext4|xfs MOUNT_POINT LAZYFS_DIR" >&2
  exit 2
fi
fs="$1"
mount_point="$2"
lazyfs="$3"
case "${fs}" in
  ext4 | xfs) ;;
  *)
    echo "unknown file system '${fs}': give ext4 or xfs" >&2
    exit 2
    ;;
esac

sudo apt-get update -q
sudo apt-get install -y -q --no-install-recommends cmake g++ libfuse3-dev fuse3 xfsprogs

# LazyFS fetches a TOML library whose CMake file asks for a minimum version that CMake 4
# no longer accepts; this lets the build go on with the oldest policies CMake 4 still has.
export CMAKE_POLICY_VERSION_MINIMUM=3.5
git init -q "${lazyfs}"
git -C "${lazyfs}" fetch -q --depth 1 "${LAZYFS_REPOSITORY}" "${LAZYFS_COMMIT}"
git -C "${lazyfs}" checkout -q FETCH_HEAD
(cd "${lazyfs}/libs/libpcache" && ./build.sh > /dev/null)
(cd "${lazyfs}/lazyfs" && ./build.sh > /dev/null)
test -x "${lazyfs}/lazyfs/build/lazyfs"

# A fresh file system per run, so the runs see its default options and nothing left behind.
image="${RUNNER_TEMP:-/tmp}/crash-${fs}.img"
truncate -s 4G "${image}"
if [ "${fs}" = ext4 ]; then
  mkfs.ext4 -q -F "${image}"
else
  mkfs.xfs -q -f "${image}"
fi
sudo mkdir -p "${mount_point}"
sudo mount -o loop "${image}" "${mount_point}"
sudo chown "$(id -u):$(id -g)" "${mount_point}"
# LazyFS mounts without root through fusermount3, which needs /dev/fuse.
if [ ! -r /dev/fuse ] || [ ! -w /dev/fuse ]; then
  sudo chmod 0666 /dev/fuse
fi
findmnt --noheadings --output TARGET,FSTYPE "${mount_point}"
