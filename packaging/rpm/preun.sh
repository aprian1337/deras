#!/bin/sh
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

if [ "$1" -eq 0 ] && [ -x /usr/bin/systemctl ]; then
  if [ -d /run/systemd/system ]; then
    systemctl --no-reload disable --now deras.service || :
  else
    systemctl --no-reload disable deras.service || :
  fi
fi
