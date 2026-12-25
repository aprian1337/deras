#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Signs .rpm packages in place with the key in PACKAGE_SIGNING_KEY, which dnf
# checks for each package besides the signature of the repository.
#
# Usage: packaging/sign-rpm.sh PACKAGE...

set -euo pipefail

if [[ $# -eq 0 ]]; then
  echo "usage: $0 PACKAGE..." >&2
  exit 2
fi
if [[ -z ${PACKAGE_SIGNING_KEY:-} ]]; then
  echo "$0: PACKAGE_SIGNING_KEY is not set" >&2
  exit 2
fi
work=$(mktemp -d)
trap 'gpgconf --homedir "${work}" --kill all; rm -rf "${work}"' EXIT
export GNUPGHOME=${work}
gpg --batch --quiet --import <<<"${PACKAGE_SIGNING_KEY}"
unset PACKAGE_SIGNING_KEY
key=$(gpg --batch --with-colons --list-secret-keys | awk -F: '$1 == "fpr" { print $10; exit }')
rpmsign --define "_gpg_name ${key}" --addsign "$@"
