/* Lake console: a read-only page over /api. No build step, no dependencies. */
"use strict";

(function () {
  const main = document.getElementById("main");
  const tip = document.getElementById("tip");
  const state = { overview: null, lang: pickLang() };

  // ---------- language ----------
  function pickLang() {
    const saved = localStorage.getItem("lake-console-lang");
    if (saved === "zh" || saved === "en") return saved;
    const langs = navigator.languages || [navigator.language || "en"];
    return langs.some((l) => String(l).toLowerCase().startsWith("zh")) ? "zh" : "en";
  }
  const tr = (zh, en) => (state.lang === "zh" ? zh : en);
  function applyLang() {
    document.documentElement.lang = state.lang === "zh" ? "zh-CN" : "en";
    document.getElementById("lang").textContent = state.lang === "zh" ? "EN" : "中文";
    document.querySelectorAll("[data-zh]").forEach((el) => {
      el.textContent = state.lang === "zh" ? el.dataset.zh : el.dataset.en;
    });
  }
  document.getElementById("lang").addEventListener("click", () => {
    state.lang = state.lang === "zh" ? "en" : "zh";
    localStorage.setItem("lake-console-lang", state.lang);
    applyLang();
    route();
  });

  // ---------- theme ----------
  const savedTheme = localStorage.getItem("lake-console-theme");
  if (savedTheme) document.documentElement.dataset.theme = savedTheme;
  document.getElementById("theme").addEventListener("click", () => {
    const dark =
      document.documentElement.dataset.theme === "dark" ||
      (!document.documentElement.dataset.theme && matchMedia("(prefers-color-scheme: dark)").matches);
    const next = dark ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    localStorage.setItem("lake-console-theme", next);
  });

  // ---------- helpers ----------
  const esc = (v) =>
    String(v == null ? "" : v).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  const fmt = (n) => (n == null ? "–" : Number(n).toLocaleString(state.lang === "zh" ? "zh-CN" : "en-US"));
  const bytes = (n) => {
    if (n == null) return "–";
    const u = ["B", "KB", "MB", "GB", "TB"];
    let i = 0;
    while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
    return `${n.toFixed(i ? 1 : 0)} ${u[i]}`;
  };
  const day = (s) => (s ? String(s).slice(0, 10) : "–");
  const when = (s) => (s ? String(s).replace("T", " ").slice(0, 16) + " UTC" : "–");

  async function api(path) {
    const res = await fetch(path, { headers: { Accept: "application/json" } });
    if (!res.ok) {
      let detail = res.statusText;
      try { detail = (await res.json()).detail || detail; } catch (_) { /* not JSON */ }
      throw new Error(`${res.status}: ${detail}`);
    }
    return res.json();
  }

  function status(kind, label) {
    const icon = { ok: "✓", warn: "!", fail: "✕", info: "i", empty: "–" }[kind] || "i";
    return `<span class="status ${esc(kind)}"><i aria-hidden="true">${icon}</i>${esc(label)}</span>`;
  }
  const stateLabel = (s) =>
    ({ ok: tr("正常", "ok"), gap: tr("有缺口", "gaps"), empty: tr("空", "empty") })[s] || s;
  const stateKind = (s) => ({ ok: "ok", gap: "warn", empty: "empty" })[s] || "info";
  const runKind = (s) => ({ success: "ok", failed: "fail", running: "info", interrupted: "warn", degraded: "warn", blocked: "warn", skipped: "empty" })[s] || "info";
  const runLabel = (s) =>
    ({ success: tr("成功", "success"), failed: tr("失败", "failed"), running: tr("运行中", "running"), interrupted: tr("中断", "interrupted"), degraded: tr("部分完成", "degraded"), blocked: tr("被阻塞", "blocked"), skipped: tr("跳过", "skipped") })[s] || s || "–";
  const checkLabel = (s) => ({ ok: tr("通过", "ok"), info: tr("信息", "info"), warn: tr("警告", "warn"), fail: tr("失败", "fail") })[s] || s;

  function tile(label, value, sub) {
    return `<div class="card tile"><div class="label">${esc(label)}</div><div class="value">${value}</div>${sub ? `<div class="sub">${sub}</div>` : ""}</div>`;
  }

  function showTip(evt, html) {
    tip.innerHTML = html;
    tip.hidden = false;
    const pad = 14;
    const r = tip.getBoundingClientRect();
    let x = evt.clientX + pad;
    let y = evt.clientY + pad;
    if (x + r.width > innerWidth - 8) x = evt.clientX - r.width - pad;
    if (y + r.height > innerHeight - 8) y = evt.clientY - r.height - pad;
    tip.style.left = `${x}px`;
    tip.style.top = `${y}px`;
  }
  const hideTip = () => { tip.hidden = true; };

  function setTab(name) {
    document.querySelectorAll("#tabs a").forEach((a) => a.classList.toggle("on", a.dataset.tab === name));
  }

  function fail(err) {
    main.innerHTML = `<p class="err">${esc(tr("读取失败：", "Could not load: "))}${esc(err.message || err)}</p>`;
  }

  // ---------- overview ----------
  async function renderOverview() {
    setTab("overview");
    main.innerHTML = `<p class="muted">${esc(tr("读取中…", "Loading…"))}</p>`;
    const [health, datasets] = await Promise.all([api("/api/health"), api("/api/datasets")]);
    const verdict = health.verdict;
    const verdictText = {
      ok: tr("湖状态正常", "The lake is in good shape"),
      warn: tr("有需要留意的地方", "Some things need attention"),
      fail: tr("有失败的检查或运行", "A check or run failed"),
    }[verdict];
    const reasons = [];
    if (health.failing_checks.length) reasons.push(tr("失败的检查：", "failing checks: ") + health.failing_checks.join(", "));
    if (health.gap.length) reasons.push(tr("有缺口：", "gaps in: ") + health.gap.join(", "));
    if (health.warning_checks.length) reasons.push(tr("警告：", "warnings: ") + health.warning_checks.join(", "));
    if (health.last_run && health.last_run.status === "failed") reasons.push(tr("最近一次运行失败", "the latest run failed"));
    const last = health.last_run;
    let html = `
      <div class="banner">${status(verdict, verdictText)}<span class="muted">${esc(reasons.join(" · "))}</span></div>
      <div class="tiles">
        ${tile(tr("数据集", "Datasets"), fmt(health.datasets), health.empty.length ? esc(tr("空：", "empty: ") + health.empty.join(", ")) : "")}
        ${tile(tr("行数", "Rows"), fmt(health.rows))}
        ${tile(tr("快照", "Snapshot"), fmt(health.snapshot), esc(tr("每次写入一个快照", "one per write")))}
        ${tile(tr("最近一次运行", "Latest run"), last ? status(runKind(last.status), runLabel(last.status)) : "–", last ? esc(when(last.started_at)) : esc(tr("没有运行记录", "no runs recorded")))}
        ${state.overview.has_report ? tile(tr("最近一次检查", "Latest check"), health.failing_checks.length ? status("fail", fmt(health.failing_checks.length) + tr(" 项失败", " failing")) : status("ok", tr("全部通过", "all passed")), esc(health.checked_at ? when(health.checked_at) : tr("还没有检查", "not checked yet"))) : ""}
      </div>`;
    html += `<h2>${esc(tr("每月行数", "Rows per month"))}</h2><div class="card" id="heat"><p class="muted">${esc(tr("读取中…", "Loading…"))}</p></div>`;
    html += `<h2>${esc(tr("数据集", "Datasets"))}</h2>${datasetTable(datasets)}`;
    main.innerHTML = html;
    main.querySelectorAll("tr[data-href]").forEach((tr_) => tr_.addEventListener("click", () => { location.hash = tr_.dataset.href; }));
    api("/api/heatmap").then(renderHeat).catch((e) => { document.getElementById("heat").innerHTML = `<p class="err">${esc(e.message)}</p>`; });
  }

  function coverageText(c) {
    if (!c) return `<span class="muted">–</span>`;
    const n = c.counts;
    let s = `${fmt(n.covered)}/${fmt(c.owed)}`;
    if (n.empty) s += ` · ${fmt(n.empty)} ${esc(tr("确认为空", "checked empty"))}`;
    if (n.lost) s += ` · ${fmt(n.lost)} ${esc(tr("已确认丢失", "known lost"))}`;
    if (n.gap) s += ` · <span class="err">${esc(tr("缺 ", "missing "))}${fmt(n.gap)}</span>`;
    return s;
  }

  function datasetTable(rows) {
    let group = null;
    let body = "";
    for (const r of rows) {
      if (r.group !== group) {
        group = r.group;
        body += `<tr class="group"><td colspan="7">${esc(group === "other" ? tr("其他", "other") : group)}</td></tr>`;
      }
      body += `<tr class="link" data-href="#/dataset/${encodeURIComponent(r.name)}">
        <td><a href="#/dataset/${encodeURIComponent(r.name)}"><code>${esc(r.name)}</code></a><div class="muted">${esc(r.description)}</div></td>
        <td class="num">${fmt(r.rows)}</td>
        <td class="num">${fmt(r.files)}</td>
        <td class="num">${esc(day(r.first))}</td>
        <td class="num">${esc(day(r.last))}</td>
        <td class="num">${coverageText(r.coverage)}</td>
        <td>${status(stateKind(r.state), stateLabel(r.state))}</td></tr>`;
    }
    return `<div class="scroll" style="max-height:none"><table>
      <thead><tr><th>${esc(tr("数据集", "Dataset"))}</th><th class="num">${esc(tr("行", "Rows"))}</th><th class="num">${esc(tr("文件", "Files"))}</th>
      <th class="num">${esc(tr("最早", "First"))}</th><th class="num">${esc(tr("最晚", "Last"))}</th><th class="num">${esc(tr("覆盖", "Coverage"))}</th><th>${esc(tr("状态", "State"))}</th></tr></thead>
      <tbody>${body}</tbody></table></div>`;
  }

  function renderHeat(data) {
    const el = document.getElementById("heat");
    const months = data.months;
    if (!months.length) { el.innerHTML = `<p class="muted">${esc(tr("还没有数据", "No data yet"))}</p>`; return; }
    const cols = `repeat(${months.length}, minmax(0, 1fr))`;
    let html = `<div class="heat">`;
    let group = null;
    const index = [];
    data.datasets.forEach((d, di) => {
      if (d.group !== group) {
        group = d.group;
        html += `<div class="gname">${esc(group === "other" ? tr("其他", "other") : group)}</div>`;
      }
      const max = Math.max(...d.rows, 1);
      const cells = d.rows.map((n, mi) => {
        const step = n ? Math.max(1, Math.ceil((7 * Math.log1p(n)) / Math.log1p(max))) : 0;
        const gap = d.gaps[mi] ? " gap" : (d.lost && d.lost[mi] ? " lost" : "");
        return `<div class="cell${gap}" style="background:var(--seq-${step})" data-d="${di}" data-m="${mi}"></div>`;
      }).join("");
      html += `<div class="name"><a href="#/dataset/${encodeURIComponent(d.name)}">${esc(d.name)}</a></div><div class="cells" style="grid-template-columns:${cols}">${cells}</div>`;
      index.push(d);
    });
    const years = Math.ceil(months.length / 12);
    const step = Math.max(1, Math.ceil(years / 12));
    const ticks = months.map((m) => {
      const y = +m.slice(0, 4);
      return `<span>${m.endsWith("-01") && y % step === 0 ? esc(String(y)) : ""}</span>`;
    }).join("");
    html += `<div></div><div class="axis" style="grid-template-columns:${cols}">${ticks}</div></div>`;
    html += `<div class="legend"><span>${esc(tr("更少", "fewer"))}</span><span class="ramp">${[1, 2, 3, 4, 5, 6, 7].map((s) => `<b style="background:var(--seq-${s})"></b>`).join("")}</span><span>${esc(tr("更多（每个数据集各自比较，对数刻度）", "more rows (each dataset against itself, log scale)"))}</span>
      <span style="margin-left:16px" class="swatch-gap"></span><span>${esc(tr("有应有而缺的单元", "owed cells missing"))}</span>
      <span style="margin-left:16px" class="swatch-lost"></span><span>${esc(tr("已确认丢失（来源不再提供）", "known lost (the source no longer has it)"))}</span></div>`;
    el.innerHTML = html;
    el.querySelectorAll(".cell").forEach((c) => {
      c.addEventListener("mousemove", (e) => {
        const d = index[+c.dataset.d];
        const mi = +c.dataset.m;
        let body = `<b>${esc(d.name)} · ${esc(months[mi])}</b>${fmt(d.rows[mi])} ${esc(tr("行", "rows"))}`;
        if (d.gaps[mi]) body += `<br><span class="err">${esc(tr("缺 ", "missing "))}${fmt(d.gaps[mi])}${esc(tr(" 个单元", " owed cells"))}</span>`;
        if (d.lost && d.lost[mi]) body += `<br>${esc(tr("已确认丢失 ", "known lost: "))}${fmt(d.lost[mi])}${esc(tr(" 个单元", " cells"))}`;
        showTip(e, body);
      });
      c.addEventListener("mouseleave", hideTip);
      c.addEventListener("click", () => { location.hash = `#/dataset/${encodeURIComponent(index[+c.dataset.d].name)}`; });
    });
  }

  // ---------- dataset ----------
  async function renderDataset(name) {
    setTab("overview");
    main.innerHTML = `<p class="muted">${esc(tr("读取中…", "Loading…"))}</p>`;
    const [d, parts, prov] = await Promise.all([
      api(`/api/datasets/${encodeURIComponent(name)}`),
      api(`/api/datasets/${encodeURIComponent(name)}/partitions`),
      api(`/api/datasets/${encodeURIComponent(name)}/provenance`),
    ]);
    const cov = d.declared_coverage;
    let html = `<p><a href="#/">← ${esc(tr("总览", "Overview"))}</a></p>
      <h1><code>${esc(d.name)}</code> ${status(stateKind(d.state), stateLabel(d.state))}</h1>
      <p class="lede">${esc(d.description)}</p>
      <div class="tiles">
        ${tile(tr("行数", "Rows"), fmt(d.rows))}
        ${tile(tr("文件", "Files"), fmt(d.files), esc(tr("分区：", "partition: ") + d.partition))}
        ${tile(tr("时间范围", "Time span"), `<span style="font-size:15px;white-space:nowrap">${esc(day(d.first))} → ${esc(day(d.last))}</span>`, d.time ? `<code>${esc(d.time)}</code>` : "")}
        ${tile(tr("覆盖", "Coverage"), `<span style="font-size:17px">${coverageText(d.coverage)}</span>`, cov ? esc(`${cov.grain}, ${cov.by === "write" ? tr("按刷新", "by refresh") : tr("按行", "by rows")}`) : esc(tr("未声明", "not declared")))}
      </div>
      <h2>${esc(tr("列", "Columns"))} <span class="muted">· ${esc(tr("主键", "key"))}: <code>${esc(d.key.join(", "))}</code>${d.available ? ` · ${esc(tr("可得时间", "available"))}: <code>${esc(d.available)}</code>` : ""}</span></h2>
      <div class="card cols">${d.columns.map((c) => `<div><code>${esc(c.name)}</code> <span class="muted">${esc(c.type)}</span></div>`).join("")}</div>`;
    html += `<h2>${esc(tr("行", "Rows"))}</h2><div class="card" id="rows-card">
      <form class="filters" id="row-filter">
        ${d.symbol_filter ? `<label title="${esc(d.symbol_filter === "security" ? tr("按证券：包括它用过的每个代码", "by security: every symbol it traded under") : "")}">${esc(tr("代码（逗号分隔）", "Symbols (comma-separated)"))}<input name="symbols" placeholder="${esc(state.overview.example || "")}" size="18"></label>` : ""}
        ${d.time ? `<label>${esc(tr("开始", "Start"))}<input name="start" type="date"></label><label>${esc(tr("结束", "End"))}<input name="end" type="date"></label>` : ""}
        <button type="submit">${esc(tr("查询", "Show"))}</button>
        <span class="muted" id="row-note"></span>
      </form><div id="rows"></div></div>`;
    const split = [];
    if (d.has_source) {
      const total = prov.reduce((a, p) => a + p.rows, 0) || 1;
      const max = Math.max(...prov.map((p) => p.rows), 1);
      split.push(`<div><h2>${esc(tr("来源", "Sources"))}</h2><div class="card bars">${prov.length ? prov.map((p) => `
        <div class="row"><code>${esc(p.source)}</code><div class="track"><div class="fill" style="width:${(100 * p.rows) / max}%"></div></div><span class="num">${fmt(p.rows)} · ${((100 * p.rows) / total).toFixed(1)}%</span></div>`).join("") : `<p class="muted">–</p>`}</div></div>`);
    }
    split.push(`<div><h2>${esc(tr("最近的修订", "Latest revisions"))}</h2><div class="scroll" style="max-height:300px"><table>
      <thead><tr><th class="num">#</th><th class="num">${esc(tr("快照", "Snapshot"))}</th><th>${esc(tr("提交时间", "Committed"))}</th><th class="num">${esc(tr("行", "Rows"))}</th><th class="num">${esc(tr("拒收", "Rejected"))}</th></tr></thead>
      <tbody>${d.revisions.map((r) => `<tr><td class="num">${esc(r.revision ?? "–")}</td><td class="num">${fmt(r.snapshot)}</td><td>${esc(when(r.committed_at))}</td><td class="num">${fmt(r.rows)}</td><td class="num">${fmt(r.rejected)}</td></tr>`).join("") || `<tr><td colspan="5" class="muted">–</td></tr>`}</tbody></table></div></div>`);
    html += `<div class="split">${split.join("")}</div>`;
    html += `<h2>${esc(tr("分区", "Partitions"))} <span class="muted">· ${fmt(parts.length)}</span></h2><div class="scroll" style="max-height:360px"><table>
      <thead><tr><th>${esc(tr("分区", "Partition"))}</th><th class="num">${esc(tr("行", "Rows"))}</th><th class="num">${esc(tr("大小", "Size"))}</th><th class="num">${esc(tr("文件", "Files"))}</th><th class="num">${esc(tr("最早", "First"))}</th><th class="num">${esc(tr("最晚", "Last"))}</th></tr></thead>
      <tbody>${parts.map((p) => `<tr><td><code>${esc(p.partition)}</code></td><td class="num">${fmt(p.rows)}</td><td class="num">${bytes(p.bytes)}</td><td class="num">${fmt(p.files)}</td><td class="num">${esc(day(p.first))}</td><td class="num">${esc(day(p.last))}</td></tr>`).join("") || `<tr><td colspan="6" class="muted">–</td></tr>`}</tbody></table></div>`;
    main.innerHTML = html;
    const form = document.getElementById("row-filter");
    const query = { offset: 0 };
    form.addEventListener("submit", (e) => {
      e.preventDefault();
      const f = new FormData(form);
      query.symbols = f.get("symbols") || "";
      query.start = f.get("start") || "";
      query.end = f.get("end") || "";
      query.offset = 0;
      loadRows(name, query);
    });
    loadRows(name, query);
  }

  async function loadRows(name, q) {
    const box = document.getElementById("rows");
    const note = document.getElementById("row-note");
    box.innerHTML = `<p class="muted">${esc(tr("读取中…", "Loading…"))}</p>`;
    const p = new URLSearchParams({ limit: "200", offset: String(q.offset || 0) });
    if (q.symbols) p.set("symbols", q.symbols);
    if (q.start) p.set("start", q.start);
    if (q.end) p.set("end", q.end);
    let page;
    try {
      page = await api(`/api/datasets/${encodeURIComponent(name)}/rows?${p}`);
    } catch (e) {
      box.innerHTML = `<p class="err">${esc(e.message)}</p>`;
      return;
    }
    const span = page.start || page.end ? `${day(page.start)} → ${day(page.end)}` : tr("全部", "all");
    note.textContent = `${span}${page.symbols.length ? " · " + page.symbols.join(", ") : ""}`;
    const head = page.columns.map((c) => `<th title="${esc(c.type)}">${esc(c.name)}</th>`).join("");
    const body = page.rows.map((r) => `<tr>${r.map((v, i) => {
      const t = page.columns[i].type;
      const numeric = /Int|Float|Decimal/.test(t);
      const shown = v == null ? `<span class="muted">null</span>` : Array.isArray(v) ? esc(v.join(", ")) : esc(numeric ? fmt(v) : v);
      return `<td class="${numeric ? "num" : ""}">${shown}</td>`;
    }).join("")}</tr>`).join("");
    const from = page.total ? page.offset + 1 : 0;
    const to = page.offset + page.rows.length;
    box.innerHTML = `<div class="scroll"><table><thead><tr>${head}</tr></thead><tbody>${body || `<tr><td class="muted">${esc(tr("没有行", "No rows"))}</td></tr>`}</tbody></table></div>
      <div class="pager"><button type="button" id="prev" ${page.offset ? "" : "disabled"}>←</button>
      <span>${fmt(from)}–${fmt(to)} / ${fmt(page.total)}</span>
      <button type="button" id="next" ${to < page.total ? "" : "disabled"}>→</button></div>`;
    box.querySelector("#prev").addEventListener("click", () => { q.offset = Math.max(0, page.offset - page.limit); loadRows(name, q); });
    box.querySelector("#next").addEventListener("click", () => { q.offset = page.offset + page.limit; loadRows(name, q); });
  }

  // ---------- runs ----------
  async function renderRuns() {
    setTab("runs");
    if (!state.overview.has_runs) { main.innerHTML = `<p class="muted">${esc(tr("这个湖没有运行记录。", "This lake keeps no run journal."))}</p>`; return; }
    const runs = await api("/api/runs?last=60");
    main.innerHTML = `<h1>${esc(tr("运行", "Runs"))}</h1><p class="lede">${esc(tr("最近的运行，最新的在前。点一行看各步骤。", "The latest runs, newest first. Click one to see its steps."))}</p>
      <div class="scroll" style="max-height:none"><table><thead><tr><th>${esc(tr("开始", "Started"))}</th><th>${esc(tr("任务", "Job"))}</th><th>${esc(tr("结果", "Outcome"))}</th><th class="num">${esc(tr("用时", "Took"))}</th><th>${esc(tr("代码", "Code"))}</th><th>${esc(tr("说明", "Note"))}</th></tr></thead>
      <tbody>${runs.map((r) => `<tr class="link" data-href="#/runs/${encodeURIComponent(r.run_id)}"><td style="white-space:nowrap">${esc(when(r.started_at))}</td><td><code>${esc(r.job)}</code></td>
        <td>${status(runKind(r.status), runLabel(r.status))}</td><td class="num">${esc(took(r.started_at, r.finished_at))}</td>
        <td class="mono muted">${esc(Object.entries(r.code || {}).map(([k, v]) => `${k} ${v}`).join(" · "))}</td><td class="muted">${esc(r.reason || runNote(r.metadata))}</td></tr>`).join("") || `<tr><td colspan="6" class="muted">–</td></tr>`}</tbody></table></div>`;
    main.querySelectorAll("tr[data-href]").forEach((row) => row.addEventListener("click", () => { location.hash = row.dataset.href; }));
  }

  function took(a, b) {
    if (!a || !b) return "–";
    const s = Math.max(0, (Date.parse(b) - Date.parse(a)) / 1000);
    return s < 90 ? `${Math.round(s)} s` : s < 5400 ? `${Math.round(s / 60)} min` : `${(s / 3600).toFixed(1)} h`;
  }
  function runNote(m) {
    if (!m || typeof m !== "object") return "";
    const bits = [];
    if (m.snapshots != null) bits.push(`${m.snapshots} ${tr("个快照", "snapshot(s)")}`);
    if (m.failed && m.failed.length) bits.push(`${tr("失败：", "failed: ")}${m.failed.join(", ")}`);
    if (m.missing && m.missing.length) bits.push(`${tr("缺：", "missing: ")}${m.missing.join(", ")}`);
    return bits.join(" · ");
  }

  async function renderRun(id) {
    setTab("runs");
    const r = await api(`/api/runs/${encodeURIComponent(id)}`);
    main.innerHTML = `<p><a href="#/runs">← ${esc(tr("运行", "Runs"))}</a></p>
      <h1><code>${esc(r.job)}</code> ${status(runKind(r.status), runLabel(r.status))}</h1>
      <p class="lede">${esc(when(r.started_at))} → ${esc(when(r.finished_at))} · ${esc(took(r.started_at, r.finished_at))} · <code>${esc(r.run_id)}</code></p>
      ${r.error ? `<pre class="card err" style="white-space:pre-wrap">${esc(r.error)}</pre>` : ""}
      <h2>${esc(tr("步骤", "Steps"))}</h2>
      <div class="scroll" style="max-height:none"><table><thead><tr><th>${esc(tr("步骤", "Step"))}</th><th>${esc(tr("结果", "Outcome"))}</th><th class="num">${esc(tr("用时", "Took"))}</th><th class="num">${esc(tr("行", "Rows"))}</th><th>${esc(tr("说明", "Detail"))}</th></tr></thead>
      <tbody>${(r.steps || []).map((s) => `<tr><td><code>${esc(s.step)}</code></td><td>${status(runKind(s.status), runLabel(s.status))}</td><td class="num">${esc(s.seconds != null ? `${Math.round(s.seconds)} s` : took(s.started_at, s.finished_at))}</td><td class="num">${fmt(s.rows)}</td><td class="muted" style="white-space:pre-wrap">${esc([s.reason, s.detail].filter(Boolean).join(": "))}</td></tr>`).join("") || `<tr><td colspan="5" class="muted">–</td></tr>`}</tbody></table></div>
      <h2>${esc(tr("记录", "Record"))}</h2><pre class="card mono" style="white-space:pre-wrap;overflow:auto">${esc(JSON.stringify(r.metadata, null, 2))}</pre>`;
  }

  // ---------- checks ----------
  async function renderChecks() {
    setTab("checks");
    const report = await api("/api/checks");
    if (!report) {
      main.innerHTML = `<h1>${esc(tr("检查", "Checks"))}</h1><p class="muted">${esc(tr("还没有检查报告。", "No check report yet."))}</p>`;
      return;
    }
    const c = report.counts;
    main.innerHTML = `<h1>${esc(tr("检查", "Checks"))}</h1>
      <p class="lede">${esc(tr("最近一次检查：", "Last checked: "))}${esc(when(report.at))}${report.snapshot != null ? ` · ${esc(tr("快照", "snapshot"))} ${fmt(report.snapshot)}` : ""}${report.command ? ` · ${esc(tr("重新检查：", "check again with "))}<code>${esc(report.command)}</code>` : ""}</p>
      <div class="tiles">${["fail", "warn", "ok", "info"].map((s) => tile(checkLabel(s), status(s, fmt(c[s] || 0)))).join("")}</div>
      <h2>${esc(tr("明细", "Details"))}</h2>
      <div class="scroll" style="max-height:none"><table><thead><tr><th>${esc(tr("结果", "Result"))}</th><th>${esc(tr("检查", "Check"))}</th><th>${esc(tr("说明", "Detail"))}</th></tr></thead>
      <tbody>${report.checks.map((k) => `<tr><td>${status(k.state, checkLabel(k.state))}</td><td><code>${esc(k.name)}</code></td><td>${esc(k.detail)}</td></tr>`).join("")}</tbody></table></div>`;
  }

  // ---------- routing ----------
  async function route() {
    hideTip();
    scrollTo(0, 0);
    const h = location.hash.replace(/^#/, "") || "/";
    try {
      if (h.startsWith("/dataset/")) await renderDataset(decodeURIComponent(h.slice(9)));
      else if (h.startsWith("/runs/")) await renderRun(decodeURIComponent(h.slice(6)));
      else if (h === "/runs") await renderRuns();
      else if (h === "/checks") await renderChecks();
      else await renderOverview();
    } catch (e) {
      fail(e);
    }
  }

  async function start() {
    applyLang();
    try {
      state.overview = await api("/api/overview");
    } catch (e) {
      fail(e);
      return;
    }
    const o = state.overview;
    document.title = o.title;
    document.getElementById("title").textContent = o.title;
    document.getElementById("meta").textContent = o.root;
    if (!o.has_report) document.querySelector('#tabs a[data-tab="checks"]').hidden = true;
    if (!o.has_runs) document.querySelector('#tabs a[data-tab="runs"]').hidden = true;
    addEventListener("hashchange", route);
    route();
  }
  start();
})();
