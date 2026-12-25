#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Makes the OpenPGP key that signs the package repositories (ADR 0016): a
# primary key that only certifies and never expires, and a subkey that signs
# for two years. PUBLIC gets the public half. PRIVATE gets the private half of
# the subkey alone, for the secret PACKAGE_SIGNING_KEY; the private primary key
# stays in this user's keyring, to renew the subkey with. RSA, because the
# rpm of every supported distribution checks it.
#
# Usage: packaging/signing-key.sh NAME PUBLIC PRIVATE

set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: $0 NAME PUBLIC PRIVATE" >&2
  exit 2
fi
gpg() { command gpg --batch --quiet --pinentry-mode loopback --passphrase '' "$@"; }

user="$1 packages <noreply@deras.aprian1337.dev>"
gpg --quick-generate-key "${user}" rsa4096 cert never
fingerprint=$(gpg --with-colons --list-keys "=${user}" | awk -F: '$1 == "fpr" { print $10; exit }')
gpg --quick-add-key "${fingerprint}" rsa4096 sign 2y
gpg --armor --export "${fingerprint}" >"$2"
(umask 077 && gpg --armor --export-secret-subkeys "${fingerprint}" >"$3")
echo "${fingerprint}"
