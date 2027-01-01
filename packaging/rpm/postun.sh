#!/bin/sh
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# After an upgrade a node that runs is restarted, once the new files are there.
if [ -d /run/systemd/system ]; then
  systemctl daemon-reload || :
  if [ "$1" -ge 1 ]; then
    systemctl try-restart deras.service || :
  fi
fi
if [ "$1" -eq 0 ] && [ -d /var/lib/deras ]; then
  echo "The streams are still in /var/lib/deras; delete that directory if you do not need them."
fi
