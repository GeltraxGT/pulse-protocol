"use strict";

/* Pulse Protocol demo: stream diagram animation + benchmark results.
   Vanilla JS, no external resources. Results are fetched from
   ../bench/results.json (written by `python3 -m bench.bench`) and
   rendered with textContent only — never innerHTML from file data. */

(function () {
  /* ---------------- Diagram ---------------- */

  var PULSE_FRAMES = [
    ["s1", "H·1"], ["s3", "H·3"], ["s1", "D·1"], ["s5", "H·5"],
    ["s3", "D·3"], ["s7", "H·7"], ["s5", "D·5"], ["s1", "D·1"],
    ["s7", "D·7"], ["s3", "D·3"], ["s5", "D·5"], ["s7", "D·7"]
  ];
  var HTTP_FRAMES = [
    ["http-req", "GET /a"], ["http-res", "200 · JSON"],
    ["http-req", "GET /b"], ["http-res", "200 · JSON"],
    ["http-req", "GET /c"], ["http-res", "200 · JSON"]
  ];
  var DURATION_S = 10;

  var diagram = document.querySelector(".diagram");
  var pulseTrack = document.getElementById("pulse-track");
  var httpTrack = document.getElementById("http-track");
  var toggle = document.getElementById("play-pause");
  var restart = document.getElementById("restart");
  var motionNote = document.getElementById("motion-note");
  var reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");

  function buildFrames(track, frames) {
    track.textContent = "";
    frames.forEach(function (frame, i) {
      var el = document.createElement("span");
      el.className = "frame " + frame[0];
      el.textContent = frame[1];
      /* Static position (also the reduced-motion layout); the CSS
         animation overrides `left` while playing. Negative delays
         spread frames evenly along the track from the first paint. */
      var fraction = i / frames.length;
      el.style.left = (2 + fraction * 88) + "%";
      el.style.animationDuration = DURATION_S + "s";
      el.style.animationDelay = (-fraction * DURATION_S) + "s";
      track.appendChild(el);
    });
  }

  function buildDiagram() {
    buildFrames(pulseTrack, PULSE_FRAMES);
    buildFrames(httpTrack, HTTP_FRAMES);
  }

  function setPaused(paused) {
    diagram.classList.toggle("paused", paused);
    toggle.setAttribute("aria-pressed", paused ? "true" : "false");
    toggle.textContent = paused ? "Play animation" : "Pause animation";
    if (!paused) {
      /* Explicit user opt-in overrides the reduced-motion default. */
      diagram.classList.add("motion-ok");
    }
  }

  buildDiagram();
  if (reducedMotion.matches) {
    setPaused(true);
    motionNote.textContent =
      "Animation paused: your system prefers reduced motion. Press play to run it anyway.";
  } else {
    setPaused(false);
  }

  toggle.addEventListener("click", function () {
    setPaused(!diagram.classList.contains("paused"));
  });
  restart.addEventListener("click", function () {
    buildDiagram();
    if (diagram.classList.contains("paused")) {
      /* Rebuilding resets the CSS animation; keep the paused state. */
      diagram.classList.remove("paused");
      void diagram.offsetWidth; /* reflow so the pause reapplies cleanly */
      diagram.classList.add("paused");
    }
  });
  if (typeof reducedMotion.addEventListener === "function") {
    reducedMotion.addEventListener("change", function (event) {
      if (event.matches) {
        diagram.classList.remove("motion-ok");
        setPaused(true);
      }
    });
  }

  /* ---------------- Benchmark results ---------------- */

  var container = document.getElementById("bench-results");

  function el(tag, className, text) {
    var node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function showState(message, showCommand) {
    container.textContent = "";
    var box = el("div", "state");
    box.appendChild(el("p", null, message));
    if (showCommand) {
      var p = el("p", null, "Generate results from the repository root: ");
      p.appendChild(el("code", null, "python3 -m bench.bench"));
      p.appendChild(document.createTextNode(
        " — then reload this page. The quick variant is "));
      p.appendChild(el("code", null, "python3 -m bench.bench --quick"));
      p.appendChild(document.createTextNode("."));
      box.appendChild(p);
    }
    container.appendChild(box);
  }

  function fmt(value, unit) {
    if (value === null || value === undefined || typeof value !== "number") return null;
    var text = value >= 1000
      ? value.toLocaleString("en-US", { maximumFractionDigits: 0 })
      : value.toLocaleString("en-US", { maximumFractionDigits: 3 });
    return text + (unit ? " " + unit : "");
  }

  function valueCell(value, unit, max, isHttp) {
    var td = el("td", isHttp ? "http-cell" : null);
    var text = fmt(value, unit);
    if (text === null) {
      td.appendChild(el("span", "unavailable", "unavailable"));
      return td;
    }
    td.appendChild(document.createTextNode(text));
    if (max > 0) {
      var bar = el("span", "bar");
      bar.style.width = Math.max(2, Math.round((value / max) * 100)) + "%";
      bar.setAttribute("aria-hidden", "true");
      td.appendChild(bar);
    }
    return td;
  }

  function get(obj, path) {
    var cur = obj;
    for (var i = 0; i < path.length; i++) {
      if (cur === null || typeof cur !== "object") return null;
      cur = cur[path[i]];
    }
    return cur === undefined ? null : cur;
  }

  function render(results) {
    var s = results && results.scenarios;
    if (!s || !s.small_latency || !s.concurrent || !s.bytes_small || !s.large_payload) {
      showState("Benchmark results file found, but it does not contain the expected scenarios yet.", true);
      return;
    }
    container.textContent = "";

    var m = results.methodology || {};
    var metaBits = [];
    if (results.generated_at) metaBits.push("Generated " + results.generated_at);
    if (m.python_version) metaBits.push("Python " + m.python_version);
    if (m.quick_mode) metaBits.push("quick mode (smaller samples)");
    metaBits.push("localhost, no TLS either side");
    container.appendChild(el("p", "bench-meta", metaBits.join(" · ")));

    if (m.pulse && m.pulse.available === false) {
      container.appendChild(el("p", "state",
        "Pulse numbers are unavailable in this results file" +
        (m.pulse.unavailable_reason ? " (" + m.pulse.unavailable_reason + ")" : "") +
        ". HTTP numbers below are real; no Pulse figures have been estimated or fabricated."));
    }

    var rows = [
      ["Small GET latency, median (n=" + (s.small_latency.samples || "?") + ")",
        get(s, ["small_latency", "pulse", "median_ms"]),
        get(s, ["small_latency", "http", "median_ms"]), "ms"],
      ["Small GET latency, p95",
        get(s, ["small_latency", "pulse", "p95_ms"]),
        get(s, ["small_latency", "http", "p95_ms"]), "ms"],
      [(s.concurrent.requests || "?") + " concurrent GETs, total time (median)",
        get(s, ["concurrent", "pulse", "total_ms_median"]),
        get(s, ["concurrent", "http", "total_ms_median"]), "ms"],
      ["Concurrent throughput",
        get(s, ["concurrent", "pulse", "requests_per_second"]),
        get(s, ["concurrent", "http", "requests_per_second"]), "req/s"],
      ["Bytes on wire, " + (s.bytes_small.requests || "?") + " small GETs (1 connection)",
        get(s, ["bytes_small", "pulse", "total_bytes"]),
        get(s, ["bytes_small", "http", "total_bytes"]), "B"],
      ["Bytes per small request",
        get(s, ["bytes_small", "pulse", "bytes_per_request"]),
        get(s, ["bytes_small", "http", "bytes_per_request"]), "B"],
      ["Large GET latency, median (" +
          fmt(s.large_payload.payload_bytes, "B payload") + ")",
        get(s, ["large_payload", "latency", "pulse", "median_ms"]),
        get(s, ["large_payload", "latency", "http", "median_ms"]), "ms"],
      ["Bytes on wire, " + (get(s, ["large_payload", "bytes", "requests"]) || "?") +
          " large GETs (1 connection)",
        get(s, ["large_payload", "bytes", "pulse", "total_bytes"]),
        get(s, ["large_payload", "bytes", "http", "total_bytes"]), "B"],
      ["Bytes per large request",
        get(s, ["large_payload", "bytes", "pulse", "bytes_per_request"]),
        get(s, ["large_payload", "bytes", "http", "bytes_per_request"]), "B"]
    ];

    var wrap = el("div", "bench-table-wrap");
    var table = el("table", "bench");
    table.appendChild(el("caption", null,
      "Lower is better, except throughput. Bars are scaled within each row. " +
      "Pulse uses one multiplexed connection; HTTP uses a keep-alive pool of " +
      (s.concurrent.http_connection_pool_size || "?") + " connections for the concurrent scenario."));
    var thead = el("thead");
    var headRow = el("tr");
    ["Scenario", "Pulse", "HTTP/1.1 + JSON"].forEach(function (label) {
      var th = el("th", null, label);
      th.scope = "col";
      headRow.appendChild(th);
    });
    thead.appendChild(headRow);
    table.appendChild(thead);
    var tbody = el("tbody");
    rows.forEach(function (row) {
      var tr = el("tr");
      var th = el("th", null, row[0]);
      th.scope = "row";
      tr.appendChild(th);
      var max = Math.max(row[1] || 0, row[2] || 0);
      tr.appendChild(valueCell(row[1], row[3], max, false));
      tr.appendChild(valueCell(row[2], row[3], max, true));
      tbody.appendChild(tr);
    });
    table.appendChild(tbody);
    wrap.appendChild(table);
    container.appendChild(wrap);

    var notes = (m.fairness_notes || []).slice();
    if (m.machine_note) notes.push(m.machine_note);
    if (notes.length) {
      var box = el("div", "methodology");
      box.appendChild(el("h3", null, "Methodology and fairness notes"));
      var ul = el("ul");
      notes.forEach(function (note) { ul.appendChild(el("li", null, String(note))); });
      box.appendChild(ul);
      container.appendChild(box);
    }
  }

  fetch("../bench/results.json", { cache: "no-store" })
    .then(function (response) {
      if (!response.ok) throw new Error("HTTP " + response.status);
      return response.json();
    })
    .then(render)
    .catch(function () {
      showState(
        "No benchmark results yet — bench/results.json could not be loaded. " +
        "That is expected before the first benchmark run; this section fills " +
        "in automatically once results exist.",
        true
      );
    });
})();
