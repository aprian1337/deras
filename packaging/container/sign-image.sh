#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Signs a pushed image and each of its platforms with Sigstore, attaches a
# signed SBOM (CycloneDX) to each platform, and verifies all of it the way a
# user does. The SBOM lists the packages of the base image and the crates of
# the program, which cargo-auditable noted in the binary.
#
# Needs cosign, syft, and jq. With COSIGN_KEY set, it signs with that key
# instead, for a test without an identity.
#
# Usage: packaging/container/sign-image.sh IMAGE@DIGEST [IDENTITY ISSUER]

set -euo pipefail

if [[ $# -ne 1 && $# -ne 3 || $1 != *@sha256:* ]]; then
  echo "usage: $0 IMAGE@DIGEST [IDENTITY ISSUER]" >&2
  exit 2
fi
image=$1
if [[ -n ${COSIGN_KEY:-} ]]; then
  with=(--key "${COSIGN_KEY}" --use-signing-config=false --tlog-upload=false)
  verify=(--key "${COSIGN_KEY%.key}.pub" --insecure-ignore-tlog=true)
else
  with=()
  verify=(--certificate-identity "$2" --certificate-oidc-issuer "$3")
fi
work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT

cosign sign --yes --recursive "${with[@]}" "${image}"
cosign verify "${verify[@]}" "${image}" >/dev/null

platforms=$(docker buildx imagetools inspect --raw "${image}" \
  | jq -r '.manifests[] | select(.platform.os == "linux") | .digest + " " + .platform.architecture')
[[ -n ${platforms} ]] || { echo "::error::${image} names no platforms" >&2 && exit 1; }
while read -r digest arch; do
  one=${image%@*}@${digest}
  sbom=${work}/${arch}.cdx.json
  syft scan --quiet --platform "linux/${arch}" "registry:${one}" -o "cyclonedx-json=${sbom}"
  jq -e '[.components[] | select(.purl // "" | startswith("pkg:cargo/"))] | length > 50' "${sbom}" >/dev/null \
    || { echo "::error::the SBOM does not list the crates of the program" >&2 && exit 1; }
  cosign attest --yes --type cyclonedx --predicate "${sbom}" "${with[@]}" "${one}"
  cosign verify "${verify[@]}" "${one}" >/dev/null
  cosign verify-attestation --type cyclonedx "${verify[@]}" "${one}" \
    | jq -r '.payload' | base64 -d | jq -r '"\(.subject[0].name): SBOM with \(.predicate.components | length) components"'
done <<<"${platforms}"
