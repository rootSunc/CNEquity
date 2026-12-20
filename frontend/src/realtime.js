// Realtime quotes (#/realtime): a watchlist streamed over SSE, one symbol's
// minute line and latest trades, and a board ranking. Everything here is
// fetched from the vendors on request and never written to the lake.
import { intradayLine } from "./charts.js";
import { tr } from "./i18n.js";
import { mergeFrame, records, stateText } from "./realtime-model.js";

const KEY = "cne-rt-symbols";
const DEFAULT_SYMBOLS = "000001.SH,399001.SZ,399006.SZ,000300.SH,600519.SH";
const BOARDS = ["all", "sh", "sz", "bj", "main", "chinext", "star", "etf"];
const SORTS = ["pct_change", "amount", "turnover_rate", "volume_ratio", "total_mcap"];

let stream = null;

export function closeRealtime() {
  if (stream) stream.close();
  stream = null;
}

function stored() {
  try {
    return globalThis.localStorage?.getItem(KEY) || DEFAULT_SYMBOLS;
  } catch {
    return DEFAULT_SYMBOLS;
  }
}

function remember(value) {
  try {
    globalThis.localStorage?.setItem(KEY, value);
  } catch {
    // private mode: the list lasts for this page only
  }
}

const num = (v, digits = 2) => (v === null || v === undefined ? "–" : Number(v).toFixed(digits));
const big = (v) => {
  if (v === null || v === undefined) return "–";
  const n = Number(v);
  if (Math.abs(n) >= 1e8) return tr(`${(n / 1e8).toFixed(2)}亿`, `${(n / 1e8).toFixed(2)}e8`);
  if (Math.abs(n) >= 1e4) return tr(`${(n / 1e4).toFixed(1)}万`, `${(n / 1e4).toFixed(1)}e4`);
  return String(n);
};
const tone = (v) => (v > 0 ? "rt-up" : v < 0 ? "rt-down" : "");
const hhmmss = (t) => (t ? String(t).slice(11, 19) : "–");

function quoteRows(rows, esc) {
  return rows.map(
    (r) => `<tr class="rt-row" data-symbol="${esc(r.symbol)}">
      <td><code>${esc(r.symbol)}</code></td><td>${esc(r.name || "")}${r.name_flag ? ` <span class="muted">${esc(r.name_flag)}</span>` : ""}</td>
      <td class="n ${tone(r.change)}">${num(r.last)}</td><td class="n ${tone(r.change)}">${num(r.pct_change)}%</td>
      <td class="n ${tone(r.change)}">${num(r.change)}</td><td class="n">${num(r.open)}</td><td class="n">${num(r.high)}</td><td class="n">${num(r.low)}</td>
      <td class="n">${big(r.volume)}</td><td class="n">${big(r.amount)}</td><td class="n">${esc(hhmmss(r.quote_time))}</td></tr>`,
  );
}

function quoteColumns() {
  return [
    tr("代码", "Symbol"), tr("名称", "Name"),
    { h: tr("最新", "Last"), n: true }, { h: tr("涨跌幅", "Change %"), n: true }, { h: tr("涨跌", "Change"), n: true },
    { h: tr("开盘", "Open"), n: true }, { h: tr("最高", "High"), n: true }, { h: tr("最低", "Low"), n: true },
    { h: tr("成交量", "Volume"), n: true }, { h: tr("成交额", "Amount"), n: true }, { h: tr("时间", "Time"), n: true },
  ];
}

export async function renderRealtime(ctx) {
  const { api, setPage, esc, dataTable, token } = ctx;
  const symbols = stored();
  setPage(
    `<section class="surface-panel report-panel">
      <div class="panel-header"><h2>${tr("自选行情", "Watchlist")}</h2><span class="panel-meta" id="rt-session">…</span></div>
      <p class="panel-note">${tr("实时从行情源获取，不写入湖。每 3 秒刷新，收盘后停止。代码、名称或拼音均可，逗号分隔。", "Fetched from the vendors just now and not written to the lake. Refreshes every 3 seconds and stops after the close. Codes, names or pinyin, separated by commas.")}</p>
      <form id="rt-form" class="ops-fields"><label>${tr("代码", "Symbols")}<input id="rt-symbols" value="${esc(symbols)}" required></label><div class="action-row"><button class="button" type="submit">${tr("查看", "Show")}</button></div></form>
      <div id="rt-quotes"></div>
    </section>
    <section class="surface-panel report-panel">
      <div class="panel-header"><h2 id="rt-detail-title">${tr("分时与逐笔", "Minute line and trades")}</h2></div>
      <p class="panel-note" id="rt-detail-note">${tr("点自选表中的一行查看。", "Click a watchlist row to show it.")}</p>
      <div id="rt-chart"></div><div id="rt-ticks"></div>
    </section>
    <section class="surface-panel report-panel">
      <div class="panel-header"><h2>${tr("板块排行", "Board ranking")}</h2></div>
      <form id="rt-board-form" class="ops-fields">
        <label>${tr("板块", "Board")}<select id="rt-board">${BOARDS.map((b) => `<option value="${b}">${b}</option>`).join("")}</select></label>
        <label>${tr("排序", "Sort")}<select id="rt-sort">${SORTS.map((s) => `<option value="${s}">${s}</option>`).join("")}</select></label>
        <label>${tr("升序", "Ascending")}<input id="rt-asc" type="checkbox"></label>
        <div class="action-row"><button class="button" type="submit">${tr("排行", "Rank")}</button></div>
      </form>
      <div id="rt-board-out"></div>
    </section>`,
    "realtime",
  );

  const book = new Map();
  const paint = (payload) => {
    mergeFrame(book, payload);
    const host = document.getElementById("rt-quotes");
    const session = document.getElementById("rt-session");
    if (!host || !session) return closeRealtime();
    session.textContent = stateText(payload.session);
    session.classList.toggle("err", !payload.session.live);
    const missing = payload.missing ? Object.keys(payload.missing) : [];
    host.innerHTML =
      dataTable(quoteColumns(), quoteRows([...book.values()], esc), tr("没有行情", "No quotes")) +
      (missing.length ? `<p class="panel-note err">${tr("取不到：", "Not answered: ")}${esc(missing.join(", "))}</p>` : "");
  };
  const watch = (value) => {
    closeRealtime();
    book.clear();
    const params = new URLSearchParams({ symbols: value });
    if (token) params.set("token", token);
    stream = new EventSource(`/api/stream/realtime?${params}`);
    stream.onmessage = (event) => paint(JSON.parse(event.data));
    stream.addEventListener("end", () => closeRealtime());
    stream.addEventListener("error", (event) => {
      const host = document.getElementById("rt-quotes");
      if (host && event.data) host.insertAdjacentHTML("beforeend", `<p class="panel-note err">${esc(JSON.parse(event.data).detail)}</p>`);
      closeRealtime();
    });
  };
  document.getElementById("rt-form").onsubmit = (event) => {
    event.preventDefault();
    const value = document.getElementById("rt-symbols").value.trim();
    remember(value);
    watch(value);
  };
  document.getElementById("rt-quotes").onclick = (event) => {
    const row = event.target.closest("tr[data-symbol]");
    if (row) void detail(row.dataset.symbol, { api, esc, dataTable });
  };
  document.getElementById("rt-board-form").onsubmit = (event) => {
    event.preventDefault();
    void board({ api, esc, dataTable });
  };
  watch(symbols);
}

async function detail(symbol, { api, esc, dataTable }) {
  const title = document.getElementById("rt-detail-title");
  const note = document.getElementById("rt-detail-note");
  const chart = document.getElementById("rt-chart");
  const ticks = document.getElementById("rt-ticks");
  title.textContent = tr(`${symbol} 分时与逐笔`, `${symbol} minute line and trades`);
  note.textContent = tr("加载中…", "Loading…");
  try {
    const line = await api(`/api/realtime/intraday/${encodeURIComponent(symbol)}`);
    note.textContent = stateText(line.session);
    intradayLine(chart, records(line));
  } catch (err) {
    note.textContent = err.message;
    chart.innerHTML = "";
  }
  try {
    const trades = await api(`/api/realtime/ticks/${encodeURIComponent(symbol)}?last=20`);
    const side = { buy: tr("买", "Buy"), sell: tr("卖", "Sell"), neutral: tr("中性", "Neutral") };
    const rows = records(trades).reverse().map(
      (r) => `<tr><td class="n">${esc(hhmmss(r.time))}</td><td class="n">${num(r.price)}</td><td class="n">${big(r.volume)}</td><td class="n">${big(r.amount)}</td><td class="${r.side === "buy" ? "rt-up" : r.side === "sell" ? "rt-down" : ""}">${esc(side[r.side] || r.side || "")}</td></tr>`,
    );
    ticks.innerHTML = dataTable(
      [{ h: tr("时间", "Time"), n: true }, { h: tr("价格", "Price"), n: true }, { h: tr("成交量", "Volume"), n: true }, { h: tr("成交额", "Amount"), n: true }, tr("方向", "Side")],
      rows,
      tr("没有逐笔成交", "No trades"),
    );
  } catch (err) {
    ticks.innerHTML = `<p class="panel-note">${esc(err.message)}</p>`;
  }
}

async function board({ api, esc, dataTable }) {
  const out = document.getElementById("rt-board-out");
  const params = new URLSearchParams({
    board: document.getElementById("rt-board").value,
    sort: document.getElementById("rt-sort").value,
    descending: String(!document.getElementById("rt-asc").checked),
    top: "20",
  });
  out.innerHTML = `<p class="muted">${tr("加载中…（全市场第一次约需 10 秒）", "Loading… (the whole market takes about 10 seconds the first time)")}</p>`;
  try {
    const payload = await api(`/api/realtime/market?${params}`);
    out.innerHTML =
      `<p class="panel-note">${esc(stateText(payload.session))}</p>` +
      dataTable(quoteColumns(), quoteRows(records(payload), esc), tr("没有行情", "No quotes"));
  } catch (err) {
    out.innerHTML = `<p class="panel-note err">${esc(err.message)}</p>`;
  }
}
