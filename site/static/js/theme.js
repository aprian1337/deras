// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

// Runs before first paint so a saved theme never flashes the other one.
(function () {
  var saved = null;
  try { saved = localStorage.getItem("deras-theme"); } catch (e) {}
  if (saved === "light" || saved === "dark") {
    document.documentElement.setAttribute("data-theme", saved);
  }
})();
