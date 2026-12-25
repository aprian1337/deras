# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# The image ghcr.io/aprian1337/deras (PLAN 5.16). It only packs the binaries of
# a release, one for each platform, so nothing is compiled here:
#
#   docker buildx build -f packaging/container/Dockerfile DIRECTORY
#
# DIRECTORY holds LICENSE, amd64/deras, arm64/deras, and an empty directory
# `data`; packaging/container/build.sh lays that out.

# glibc, libgcc and the CA certificates, and no shell. Dependabot moves the digest.
FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd

ARG TARGETARCH
COPY LICENSE /usr/share/licenses/deras/LICENSE
COPY --chmod=755 ${TARGETARCH}/deras /usr/bin/deras
# A volume mounted here takes over the owner, so the node can write to it.
COPY --chown=65532:65532 --chmod=700 data /var/lib/deras

# The first says who upgrades the program: whoever pulls the image. Clients are
# outside the container, so the node listens on all of its addresses.
ENV DERAS_CONTAINER=1 \
    DERAS_DATA_DIR=/var/lib/deras \
    DERAS_LISTEN_NATIVE=0.0.0.0:7400
VOLUME /var/lib/deras
EXPOSE 7400
USER 65532:65532
ENTRYPOINT ["/usr/bin/deras"]
CMD ["start"]
