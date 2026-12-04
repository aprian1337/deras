// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

(function () {
  var root = document.documentElement;
  var media = window.matchMedia("(prefers-color-scheme: dark)");

  function current() {
    var set = root.getAttribute("data-theme");
    if (set === "light" || set === "dark") return set;
    return media.matches ? "dark" : "light";
  }

  // Code highlighting ships one stylesheet per theme; follow the chosen theme.
  function syncCodeCss(theme) {
    var links = document.querySelectorAll("link[data-theme-css]");
    for (var i = 0; i < links.length; i++) {
      var forTheme = links[i].getAttribute("data-theme-css");
      if (root.hasAttribute("data-theme")) {
        links[i].media = forTheme === theme ? "all" : "not all";
      }
    }
  }

  var toggle = document.querySelector(".theme-toggle");
  function label() {
    var next = current() === "dark" ? "light" : "dark";
    toggle.setAttribute("data-next", next);
    toggle.setAttribute("aria-label", "Switch to " + next + " theme");
    toggle.title = "Switch to " + next + " theme";
  }

  if (toggle) {
    toggle.hidden = false;
    label();
    toggle.addEventListener("click", function () {
      var next = current() === "dark" ? "light" : "dark";
      root.setAttribute("data-theme", next);
      try { localStorage.setItem("deras-theme", next); } catch (e) {}
      syncCodeCss(next);
      label();
    });
    media.addEventListener("change", function () {
      if (!root.hasAttribute("data-theme")) label();
    });
  }
  syncCodeCss(current());

  // The docs menu is open by default so it works without JavaScript; on narrow
  // screens it starts folded so the page content comes first.
  var menu = document.querySelector(".docs-menu");
  if (menu && window.matchMedia("(max-width: 959px)").matches) menu.open = false;

  // "/" focuses search, unless the reader is already typing somewhere.
  document.addEventListener("keydown", function (event) {
    if (event.key !== "/" || event.ctrlKey || event.metaKey || event.altKey) return;
    var target = event.target;
    if (target && (target.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName))) return;
    var input = document.getElementById("search-input") || document.getElementById("site-search-input");
    if (input && input.offsetParent !== null) {
      event.preventDefault();
      input.focus();
    } else {
      var link = document.querySelector(".site-nav__search-link");
      if (link) { event.preventDefault(); window.location.href = link.href; }
    }
  });
})();
