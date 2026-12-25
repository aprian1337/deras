#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

"""Serves the package repositories to a test the way the site does.

The site redirects to a branch of the repository and to its GitHub Releases;
this reads the same rules from site/public/_redirects and leads to local
directories instead, so the test covers the rules too.

Usage: repository-server.py PORT RELEASES REPOSITORIES KEY
"""

import re
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SITE = "https://deras.aprian1337.dev"
RELEASES = "https://github.com/aprian1337/deras/releases/download/"
BRANCH = "https://raw.githubusercontent.com/aprian1337/deras/packages/"

port, releases, repositories, key = int(sys.argv[1]), *map(Path, sys.argv[2:])
here = f"http://127.0.0.1:{port}"


def rules():
    for line in (ROOT / "site/public/_redirects").read_text().splitlines():
        if line.startswith("/"):
            source, target, status = line.split()
            pattern = re.sub(r":(\w+)", r"(?P<\1>[^/]+)", source)
            yield re.compile(pattern.replace("*", "(?P<splat>.*)")), target, int(status)


RULES = list(rules())


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        for pattern, target, status in RULES:
            if found := pattern.fullmatch(self.path):
                for name, value in found.groupdict().items():
                    target = target.replace(f":{name}", value)
                target = target.replace(RELEASES, f"{here}/releases/").replace(
                    BRANCH, f"{here}/branch/"
                )
                self.send_response(status)
                self.send_header("Location", target)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
        super().do_GET()

    def translate_path(self, path):
        top, _, rest = path.lstrip("/").partition("/")
        if top == "releases":
            return str(releases / rest)
        if top == "branch":
            return str(repositories / rest)
        if path == "/deras.asc":
            return str(key)
        return str(ROOT / "nothing here")


ThreadingHTTPServer(("127.0.0.1", port), Handler).serve_forever()
