#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Builds the container image from built binaries, for the platforms there is
# one for. What follows the binaries goes to `docker buildx build`.
#
# Usage: packaging/container/build.sh [--amd64 BINARY] [--arm64 BINARY] -- [BUILDX OPTION...]
# Example: packaging/container/build.sh --amd64 target/debug/deras -- --load -t deras:dev

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
context=$(mktemp -d)
trap 'rm -rf "${context}"' EXIT
platforms=()
while [[ $# -gt 0 ]]; do
  case $1 in
    --amd64 | --arm64)
      mkdir "${context}/${1#--}"
      cp "$2" "${context}/${1#--}/deras"
      platforms+=("linux/${1#--}")
      shift 2
      ;;
    --)
      shift
      break
      ;;
    *)
      echo "usage: $0 [--amd64 BINARY] [--arm64 BINARY] -- [BUILDX OPTION...]" >&2
      exit 2
      ;;
  esac
done
if [[ ${#platforms[@]} -eq 0 ]]; then
  echo "$0: give the binary of at least one platform" >&2
  exit 2
fi
mkdir "${context}/data"
cp "${here}/../../LICENSE" "${context}/"
docker buildx build --file "${here}/Dockerfile" \
  --platform "$(IFS=, && echo "${platforms[*]}")" "$@" "${context}"
