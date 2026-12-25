#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Writes the signed apt and dnf repositories of a set of releases (PLAN 5.16,
# ADR 0016): the metadata only. The packages stay where they are, in the
# GitHub Releases, and site/public/_redirects leads there.
#
# RELEASES holds a directory for each release, named by its tag, with the
# release's packages. REPOSITORIES gets apt/ and rpm/; what it held before is
# replaced, except what a client that read the old index still asks for.
#
# PACKAGE_SIGNING_KEY is the armored private key. Needs apt-ftparchive
# (apt-utils), createrepo_c, and gpg.
#
# Usage: packaging/repositories.sh RELEASES REPOSITORIES

set -euo pipefail

if [[ $# -ne 2 || ! -d $1 ]]; then
  echo "usage: $0 RELEASES REPOSITORIES" >&2
  exit 2
fi
if [[ -z ${PACKAGE_SIGNING_KEY:-} ]]; then
  echo "$0: PACKAGE_SIGNING_KEY is not set" >&2
  exit 2
fi
releases=$(realpath "$1")
mkdir -p "$2"
repositories=$(realpath "$2")

work=$(mktemp -d)
trap 'gpgconf --homedir "${work}/gnupg" --kill all; rm -rf "${work}"' EXIT
export GNUPGHOME=${work}/gnupg
mkdir -m 700 "${GNUPGHOME}"
gpg --batch --quiet --import <<<"${PACKAGE_SIGNING_KEY}"
unset PACKAGE_SIGNING_KEY
sign() { gpg --batch --yes --armor "$@"; }

# apt: one suite, `stable`, that every supported Debian and Ubuntu uses.
apt=${work}/apt
suite=${apt}/dists/stable
for package in "${releases}"/*/*.deb; do
  tag=$(basename "$(dirname "${package}")")
  mkdir -p "${apt}/pool/${tag}"
  cp "${package}" "${apt}/pool/${tag}/"
done
cd "${apt}"
for arch in amd64 arm64; do
  index=${suite}/main/binary-${arch}
  mkdir -p "${index}"
  apt-ftparchive --arch "${arch}" packages pool >"${index}/Packages"
  xz --keep "${index}/Packages"
  gzip --keep --no-name "${index}/Packages"
done
apt-ftparchive \
  -o APT::FTPArchive::Release::Origin=Deras \
  -o APT::FTPArchive::Release::Label=Deras \
  -o APT::FTPArchive::Release::Suite=stable \
  -o APT::FTPArchive::Release::Codename=stable \
  -o APT::FTPArchive::Release::Architectures="amd64 arm64" \
  -o APT::FTPArchive::Release::Components=main \
  -o APT::FTPArchive::Release::Acquire-By-Hash=yes \
  release "${suite}" >"${work}/Release"
mv "${work}/Release" "${suite}/Release"
sign --clearsign --output "${suite}/InRelease" "${suite}/Release"
sign --detach-sign --output "${suite}/Release.gpg" "${suite}/Release"
# apt asks for an index by its hash, so that an index and a Release from
# before and after an update never meet.
for index in "${suite}"/main/binary-*; do
  mkdir -p "${index}/by-hash/SHA256"
  for file in "${index}"/Packages*; do
    cp "${file}" "${index}/by-hash/SHA256/$(sha256sum "${file}" | cut -d ' ' -f 1)"
  done
done
rm -r pool

# dnf: the files of its index are named by their hash already.
for arch in x86_64 aarch64; do
  rpm=${work}/rpm/${arch}
  mkdir -p "${rpm}"
  for package in "${releases}"/*/*."${arch}".rpm; do
    [[ -e ${package} ]] || continue
    tag=$(basename "$(dirname "${package}")")
    mkdir -p "${rpm}/packages/${tag}"
    cp "${package}" "${rpm}/packages/${tag}/"
  done
  createrepo_c --quiet --no-database "${rpm}"
  sign --detach-sign --output "${rpm}/repodata/repomd.xml.asc" "${rpm}/repodata/repomd.xml"
  rm -rf "${rpm}/packages"
done

# What the index before this one names, for whoever has just read that one.
old=${repositories}
for file in "${old}"/apt/dists/stable/main/binary-*/by-hash/SHA256/*; do
  if [[ -e ${file} ]] && grep -q "$(basename "${file}")" "${old}/apt/dists/stable/Release"; then
    cp --update=none "${file}" "${work}/${file#"${old}/"}"
  fi
done
for file in "${old}"/rpm/*/repodata/*-*.xml.*; do
  if [[ -e ${file} ]] && grep -q "$(basename "${file}")" "$(dirname "${file}")/repomd.xml"; then
    cp --update=none "${file}" "${work}/${file#"${old}/"}"
  fi
done
rm -rf "${repositories}/apt" "${repositories}/rpm"
mv "${work}/apt" "${work}/rpm" "${repositories}/"
find "${repositories}/apt" "${repositories}/rpm" -type f | sort
