#!/bin/sh
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Fedora decides whether services start by itself (its presets), so this
# starts nothing.
systemd-sysusers deras.conf
if [ -d /run/systemd/system ]; then
  systemctl daemon-reload
fi
if [ "$1" -eq 1 ] && [ -x /usr/bin/systemctl ]; then
  systemctl --no-reload preset deras.service || :
fi
