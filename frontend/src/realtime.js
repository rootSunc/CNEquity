// Realtime quotes (#/realtime): a watchlist streamed over SSE, the selected
// symbol's quote, minute line, book and trades, and a board ranking. Everything
// here is fetched from the vendors on request and never written to the lake.
import { intradayLine } from "./charts.js";
import { tr } from "./i18n.js";
import {
  BOARDS,
  MAX_SYMBOLS,
  SORTS,
  addSymbols,
  big,
  boardName,
  bookLevels,
  hhmmss,
  joinSymbols,
  mergeFrame,
  parseSymbols,
  pct,
  px,
  records,
  removeSymbol,
  resolveWatchlist,
  sessionLine,
  sessionTone,
  signed,
  sortName,
  tone,
} from "./realtime-model.js";

const KEY = "cne-rt-symbols";
const DEFAULT_SYMBOLS = "000001.SH,399001.SZ,399006.SZ,000300.SH,600519.SH";
const BOARD_TOP = 30;
const TICKS = 30;

let stream = null;
let haltStream = false;
let timers = [];
let page = null;

export function closeRealtime() {
  haltStream = true;
  if (stream) stream.close();
  stream = null;
  for (const id of timers) clearInterval(id);
  timers = [];
  page = null;
}

function stored() {
  try {
    return globalThis.localStorage?.getItem(KEY) || DEFAULT_SYMBOLS;
  } catch {
    return DEFAULT_SYMBOLS;
  }
}

function remember(list) {
  try {
    globalThis.localStorage?.setItem(KEY, joinSymbols(list));
  } catch {
    // private mode: the list lasts for this page only
  }
}

function later(fn, ms) {
  const id = setInterval(fn, ms);
  timers.push(id);
  return id;
}

function chip(key, label, on, attr) {
  return `<button type="button" class="rt-chip${on ? " on" : ""}" ${attr}="${key}">${label}</button>`;
}

function shell() {
  const boards = BOARDS.map((key) => chip(key, boardName(key), key === "all", "data-board")).join("");
  const sorts = SORTS.map(([column, desc]) =>
    chip(`${column}:${desc ? "1" : "0"}`, sortName(column, desc), column === "pct_change" && desc, "data-sort"),
  ).join("");
  return `
    <div id="rt-page">
      <section class="page-heading">
        <div class="heading-row">
          <div>
            <h1>${tr("行情", "Quotes")}</h1>
            <p class="meta-row"><span class="rt-session tone-muted" id="rt-session">…</span></p>
          </div>
        </div>
      </section>
      <details class="rt-about"><summary>${tr("关于本页", "About this page")}</summary><p class="panel-note">${tr("当场从行情源取，不写入湖。价格未复权。交易时段每 3 秒更新自选。", "Fetched from the vendors just now and not written to the lake. Prices are unadjusted. The watchlist refreshes every 3 seconds while the session is live.")}</p></details>
      <section class="surface-panel report-panel rt-cost">
        <details class="rt-market-body">
          <summary>${tr("期货开仓资金估算", "Futures opening costs")}</summary>
          <form id="rt-cost" class="action-row">
            <label>${tr("交易所或品种", "Exchange or product")}
              <input name="board" list="rt-exchanges" placeholder="all / shf / rb" autocomplete="off">
            </label>
            <datalist id="rt-exchanges">${["all","shf","ine","czc","dce","gfe","cfe"].map(key => `<option value="${key}"></option>`).join("")}</datalist>
            <label>${tr("方向", "Side")}
              <select name="side"><option value="long">${tr("做多","Long")}</option><option value="short">${tr("做空","Short")}</option></select>
            </label>
            <label>${tr("预算（元）", "Budget (CNY)")}
              <input type="number" min="0" step="0.01" name="capital" placeholder="${tr("不限", "Any")}">
            </label>
            <button type="submit" class="button button-primary">${tr("估算", "Estimate")}</button>
          </form>
          <p class="panel-note">${tr("按最小限价开仓手数、最新成交价和一般持仓费率估算，金额单位为元。填写预算后只显示预算内的合约。实际保证金、手续费和交易权限以期货公司为准。", "Minimum limit order at the latest trade and general margin rates, in CNY. A budget filters to estimates within it. Your broker sets actual fees, margin and permissions.")}</p>
          <div id="rt-cost-result" aria-live="polite"></div>
        </details>
      </section>
      <div class="rt-desk">
        <section class="surface-panel report-panel rt-watch">
          <div class="panel-header">
            <h2>${tr("自选", "Watchlist")}</h2>
            <span class="panel-meta" id="rt-count"></span>
          </div>
          <form id="rt-add" class="rt-add">
            <label class="search-field">
              <input id="rt-symbol" autocomplete="off" spellcheck="false" placeholder="${tr("代码、名称或拼音", "Code, name or pinyin")}">
            </label>
            <button class="button button-primary" type="submit">${tr("添加", "Add")}</button>
          </form>
          <p class="panel-note" id="rt-watch-note"></p>
          <div id="rt-quotes" class="rt-watch-list" role="listbox" aria-label="${tr("自选", "Watchlist")}"></div>
        </section>
        <section class="surface-panel report-panel rt-inspect">
          <div id="rt-detail"><p class="muted">${tr("从自选或排行里选一只证券。", "Pick a symbol from the watchlist or the ranking.")}</p></div>
        </section>
      </div>
      <section class="surface-panel report-panel rt-market">
        <div class="panel-header">
          <h2>${tr("市场排行", "Market ranking")}</h2>
          <div class="action-row">
            <span class="panel-meta" id="rt-board-meta"></span>
            <button type="button" class="button button-ghost" id="rt-board-refresh">${tr("刷新排行", "Refresh ranking")}</button>
          </div>
        </div>
        <details class="rt-market-body" open>
          <summary>${tr("收起或展开排行", "Show or hide the ranking")}</summary>
          <div class="rt-filters">
            <div class="rt-chips" role="group" aria-label="${tr("板块", "Board")}">${boards}</div>
            <div class="rt-chips" role="group" aria-label="${tr("排序", "Sort")}">${sorts}</div>
          </div>
          <div id="rt-board-out"><p class="muted">${tr("正在读取排行…", "Loading ranking…")}</p></div>
        </details>
      </section>
    </div>`;
}

function watchItem(token, row, selected, flash, esc) {
  const symbol = row?.symbol || token;
  const live = row?.origin === "realtime" || !row?.origin ? tr("当场", "Live") : row.origin;
  const lake = row?.lake_name && row.lake_name !== row.name ? ` · ${tr("湖内", "Lake")} ${row.lake_name}` : "";
  const name = row ? `${row.name || symbol}${row.name_flag ? ` ${row.name_flag}` : ""}` : token;
  const on = selected && (selected === symbol || selected === token);
  return `<div class="rt-item${on ? " on" : ""}${flash ? ` ${flash}` : ""}" role="option" aria-selected="${on ? "true" : "false"}">
    <button type="button" class="rt-item-main" data-symbol="${esc(symbol)}" data-token="${esc(token)}">
      <span class="rt-item-id"><strong>${esc(name)}</strong><code>${esc(symbol)}</code><span class="muted">${esc(live)}${esc(lake)}</span></span>
      <span class="rt-item-px ${tone(row?.change)}"><b>${px(row?.last)}</b><span>${pct(row?.pct_change)}</span></span>
    </button>
    <button type="button" class="rt-item-x" data-remove="${esc(token)}" aria-label="${tr("移除", "Remove")} ${esc(name)}">×</button>
  </div>`;
}

function stats(row) {
  const cells = [
    [tr("今开", "Open"), px(row.open)],
    [tr("最高", "High"), px(row.high)],
    [tr("最低", "Low"), px(row.low)],
    [tr("昨收", "Prev close"), px(row.prev_close)],
    [tr("均价", "Average"), px(row.avg_price)],
    [tr("成交量", "Volume"), big(row.volume)],
    [tr("成交额", "Amount"), big(row.amount)],
    [tr("换手", "Turnover"), row.turnover_rate == null ? "–" : `${px(row.turnover_rate)}%`],
    [tr("量比", "Vol. ratio"), px(row.volume_ratio)],
    [tr("涨停", "Limit up"), px(row.limit_up)],
    [tr("跌停", "Limit down"), px(row.limit_down)],
    [tr("时间", "Time"), hhmmss(row.quote_time)],
  ];
  return `<div class="rt-stats">${cells
    .map(([label, value]) => `<div><span>${label}</span><b>${value}</b></div>`)
    .join("")}</div>`;
}

function bookHtml(row, esc) {
  const levels = bookLevels(row);
  if (!levels) return `<p class="panel-note">${tr("这只证券没有五档盘口。", "No five-level book for this symbol.")}</p>`;
  const rows = levels
    .map((lv) => {
      const label = lv.side === "ask" ? tr(`卖${lv.level}`, `Ask ${lv.level}`) : tr(`买${lv.level}`, `Bid ${lv.level}`);
      return `<tr><td>${label}</td><td class="n ${lv.side === "ask" ? "rt-down" : "rt-up"}">${px(lv.price)}</td><td class="n">${esc(big(lv.volume))}</td></tr>`;
    })
    .join("");
  return `<table class="rt-book"><thead><tr><th>${tr("档位", "Level")}</th><th class="n">${tr("价格", "Price")}</th><th class="n">${tr("量", "Size")}</th></tr></thead><tbody>${rows}</tbody></table>`;
}

function ticksHtml(payload, esc, dataTable) {
  const side = { buy: tr("买", "Buy"), sell: tr("卖", "Sell"), neutral: tr("中性", "Neutral") };
  const rows = records(payload)
    .reverse()
    .map(
      (r) =>
        `<tr><td class="n">${esc(hhmmss(r.time))}</td><td class="n">${px(r.price)}</td><td class="n">${big(r.volume)}</td><td class="${r.side === "buy" ? "rt-up" : r.side === "sell" ? "rt-down" : ""}">${esc(side[r.side] || r.side || "")}</td></tr>`,
    );
  return dataTable(
    [{ h: tr("时间", "Time"), n: true }, { h: tr("价格", "Price"), n: true }, { h: tr("成交量", "Volume"), n: true }, tr("方向", "Side")],
    rows,
    tr("没有逐笔成交", "No trades"),
  );
}

function rankingTable(rows, watch, selected, esc) {
  if (!rows.length) return `<p class="empty-table"><span>${tr("没有行情", "No quotes")}</span></p>`;
  const body = rows
    .map((r, i) => {
      const on = selected === r.symbol;
      const watched = watch.has(r.symbol);
      return `<tr class="rt-row${on ? " on" : ""}" data-symbol="${esc(r.symbol)}">
        <td class="n muted">${i + 1}</td>
        <td><span class="rt-rank-name"><strong>${esc(r.name || r.symbol)}</strong>${r.name_flag ? ` <span class="muted">${esc(r.name_flag)}</span>` : ""}<code>${esc(r.symbol)}</code><span class="muted">${tr("当场", "Live")}</span></span></td>
        <td class="n ${tone(r.change)}">${px(r.last)}</td>
        <td class="n ${tone(r.change)}">${pct(r.pct_change)}</td>
        <td class="n">${big(r.amount)}</td>
        <td class="n">${r.turnover_rate == null ? "–" : `${px(r.turnover_rate)}%`}</td>
        <td>${watched ? `<span class="muted">${tr("已在自选", "Watching")}</span>` : `<button type="button" class="button button-ghost rt-add-rank" data-add="${esc(r.symbol)}">${tr("加入自选", "Watch")}</button>`}</td>
      </tr>`;
    })
    .join("");
  return `<div class="scroll"><table>
    <thead><tr><th class="n">#</th><th>${tr("证券", "Symbol")}</th><th class="n">${tr("最新", "Last")}</th><th class="n">${tr("涨跌幅", "Change %")}</th><th class="n">${tr("成交额", "Amount")}</th><th class="n">${tr("换手", "Turnover")}</th><th></th></tr></thead>
    <tbody>${body}</tbody>
  </table></div>`;
}

export async function renderRealtime(ctx) {
  const { api, setPage, esc, dataTable, token } = ctx;
  const state = {
    symbols: parseSymbols(stored()),
    book: new Map(),
    lasts: new Map(),
    selected: null,
    session: null,
    primed: false,
    board: "all",
    sort: "pct_change",
    descending: true,
    ranking: [],
    detailSeq: 0,
    boardSeq: 0,
    alive: true,
  };
  page = state;
  setPage(shell(), "realtime");
  const root = document.getElementById("rt-page");
  if (!root) return;

  root.querySelector("#rt-cost").addEventListener("submit", async (event) => {
    event.preventDefault();
    const form = event.currentTarget;
    const out = root.querySelector("#rt-cost-result");
    const data = new FormData(form);
    const query = new URLSearchParams({ mode: "cost", board: data.get("board").trim() || "all", side: data.get("side"), top: "200" });
    if (data.get("capital")) {
      query.set("capital", data.get("capital"));
      query.set("affordable_only", "true");
    }
    const button = form.querySelector("button");
    button.disabled = true;
    out.textContent = tr("正在获取合约参数，首次查询可能需要几分钟…", "Loading contract terms. The first request may take several minutes…");
    try {
      const result = await api(`/api/realtime/futures?${query}`);
      if (page !== state) return;
      const lines = records(result).map(row => {
        const cells = [row.min_capital, row.min_open_lots, row.min_open_fee, row.min_margin, row.price]
          .map(x => `<td class="n">${x == null ? "—" : esc(Number(x).toLocaleString(undefined, { maximumFractionDigits: 4 }))}</td>`).join("");
        return `<tr><td>${esc(row.symbol)}</td>${cells}<td>${esc(row.cost_status === "ok" ? row.source : [row.cost_status, row.params_status].filter(x => x !== "ok").join(" · "))}</td></tr>`;
      });
      const amounts = [tr("所需资金", "Required"), tr("最小开仓手数", "Min lots"), tr("开仓手续费", "Opening fee"), tr("保证金", "Margin"), tr("价格", "Price")];
      const headings = [tr("合约", "Contract"), ...amounts.map(h => ({ h, n: true })), tr("来源或缺失原因", "Sources or issue")];
      out.innerHTML = `<p class="panel-note">${esc(result.session.date)} · ${tr("按所需资金从低到高，最多 200 条", "Lowest estimates first, up to 200 rows")}</p>` +
        dataTable(headings, lines, tr("没有符合条件的估算，请检查预算和数据覆盖。", "No estimates match. Check budget and coverage.")) +
        (result.notes || []).map(note => `<p class="panel-note">${esc(note)}</p>`).join("");
    } catch (error) {
      out.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });

  const watchSet = () => new Set([...state.book.keys(), ...state.symbols]);

  const paintSession = (session) => {
    state.session = session;
    const el = document.getElementById("rt-session");
    if (!el || !session) return;
    el.textContent = sessionLine(session);
    el.className = `rt-session tone-${sessionTone(session)}`;
  };

  const paintWatch = (missing) => {
    const host = document.getElementById("rt-quotes");
    const count = document.getElementById("rt-count");
    const note = document.getElementById("rt-watch-note");
    if (!host) return;
    if (count) count.textContent = tr(`${state.symbols.length} / ${MAX_SYMBOLS}`, `${state.symbols.length} / ${MAX_SYMBOLS}`);
    if (!state.symbols.length) {
      host.innerHTML = `<p class="rt-empty">${tr("还没有自选。输入代码、名称或拼音添加。", "Nothing on the watchlist yet. Add a code, name or pinyin.")}</p>`;
    } else {
      host.innerHTML = state.symbols
        .map((token) => {
          const row = [...state.book.values()].find((r) => r.symbol === token) || state.book.get(token);
          const prev = row ? state.lasts.get(row.symbol) : undefined;
          let flash = "";
          if (row && prev != null && row.last != null && row.last !== prev) flash = row.last > prev ? "flash-up" : "flash-down";
          if (row?.last != null) state.lasts.set(row.symbol, row.last);
          return watchItem(token, row, state.selected, flash, esc);
        })
        .join("");
    }
    if (note && missing) {
      note.textContent = missing.length ? tr(`取不到：${missing.join("、")}`, `Not answered: ${missing.join(", ")}`) : "";
      note.classList.toggle("err", missing.length > 0);
    }
  };

  const paintDetailHead = (row, extra = "") => {
    const host = document.getElementById("rt-detail");
    if (!host || !row) return;
    const watched = watchSet().has(row.symbol);
    host.innerHTML = `
      <div class="rt-quote-head">
        <div>
          <h2>${esc(row.name || row.symbol)}${row.name_flag ? ` <span class="muted">${esc(row.name_flag)}</span>` : ""}</h2>
          <p class="meta-row"><code>${esc(row.symbol)}</code><span>${tr("当场行情", "Live quote")}</span>${row.lake_name && row.lake_name !== row.name ? `<span>${tr("湖内名称", "Lake name")} ${esc(row.lake_name)}</span>` : ""}${row.quote_time ? `<span>${esc(hhmmss(row.quote_time))}</span>` : ""}</p>
        </div>
        <div class="rt-last ${tone(row.change)}">
          <strong>${px(row.last)}</strong>
          <span>${signed(row.change)}　${pct(row.pct_change)}</span>
        </div>
        ${watched ? "" : `<button type="button" class="button" data-add="${esc(row.symbol)}">${tr("加入自选", "Watch")}</button>`}
      </div>
      ${stats(row)}
      <div id="rt-chart"></div>
      <div class="rt-split">
        <div><h3>${tr("五档", "Book")}</h3><div id="rt-book">${bookHtml(row, esc)}</div></div>
        <div><h3>${tr("逐笔", "Trades")}</h3><div id="rt-ticks">${extra}</div></div>
      </div>`;
  };

  const stopTimers = () => {
    for (const id of timers) clearInterval(id);
    timers = [];
  };

  const loadDetail = async (symbol, { quiet } = {}) => {
    const seq = ++state.detailSeq;
    state.selected = symbol;
    paintWatch();
    const host = document.getElementById("rt-detail");
    if (!host) return;
    if (!quiet) host.innerHTML = `<p class="muted">${tr("正在读取", "Loading")} ${esc(symbol)}…</p>`;
    let quote;
    try {
      quote = await api(`/api/realtime/quote?symbols=${encodeURIComponent(symbol)}&depth=true`);
    } catch (err) {
      if (seq !== state.detailSeq || page !== state) return;
      host.innerHTML = `<p class="panel-note err">${esc(err.message)}</p>`;
      return;
    }
    if (seq !== state.detailSeq || page !== state) return;
    paintSession(quote.session);
    const row = records(quote)[0];
    if (!row) {
      host.innerHTML = `<p class="panel-note err">${tr("没有这只证券的行情。", "No quote for this symbol.")}</p>`;
      return;
    }
    state.selected = row.symbol;
    state.book.set(row.symbol, { ...state.book.get(row.symbol), ...row });
    paintDetailHead(row, `<p class="muted">${tr("正在读取逐笔…", "Loading trades…")}</p>`);
    paintWatch();
    const chart = document.getElementById("rt-chart");
    try {
      const line = await api(`/api/realtime/intraday/${encodeURIComponent(row.symbol)}`);
      if (seq !== state.detailSeq || page !== state) return;
      if (chart) intradayLine(chart, records(line), { prevClose: row.prev_close });
    } catch (err) {
      if (seq !== state.detailSeq || page !== state) return;
      if (chart) chart.innerHTML = `<p class="panel-note err">${esc(err.message)}</p>`;
    }
    const ticks = document.getElementById("rt-ticks");
    try {
      const trades = await api(`/api/realtime/ticks/${encodeURIComponent(row.symbol)}?last=${TICKS}`);
      if (seq !== state.detailSeq || page !== state) return;
      if (ticks) ticks.innerHTML = ticksHtml(trades, esc, dataTable);
    } catch (err) {
      if (seq !== state.detailSeq || page !== state) return;
      const none = /does not cover/.test(err.message);
      if (ticks) {
        ticks.innerHTML = `<p class="panel-note">${esc(none ? tr("指数没有逐笔成交。", "Indices have no trade-by-trade data.") : err.message)}</p>`;
      }
    }
  };

  const refreshDetail = async () => {
    if (!state.selected || page !== state) return;
    const symbol = state.selected;
    const seq = state.detailSeq;
    try {
      const quote = await api(`/api/realtime/quote?symbols=${encodeURIComponent(symbol)}&depth=true`);
      if (seq !== state.detailSeq || page !== state) return;
      paintSession(quote.session);
      const row = records(quote)[0];
      if (!row) return;
      state.book.set(row.symbol, { ...state.book.get(row.symbol), ...row });
      const head = document.querySelector("#rt-detail .rt-quote-head");
      if (head) {
        const last = head.querySelector(".rt-last");
        if (last) {
          last.className = `rt-last ${tone(row.change)}`;
          last.innerHTML = `<strong>${px(row.last)}</strong><span>${signed(row.change)}　${pct(row.pct_change)}</span>`;
        }
        const book = document.getElementById("rt-book");
        if (book) book.innerHTML = bookHtml(row, esc);
        const statHost = document.querySelector("#rt-detail .rt-stats");
        if (statHost) statHost.outerHTML = stats(row);
      }
      paintWatch();
    } catch {
      // Keep the last good quote on screen; the next tick retries.
    }
    try {
      const trades = await api(`/api/realtime/ticks/${encodeURIComponent(symbol)}?last=${TICKS}`);
      if (seq !== state.detailSeq || page !== state) return;
      const ticks = document.getElementById("rt-ticks");
      if (ticks) ticks.innerHTML = ticksHtml(trades, esc, dataTable);
    } catch {
      /* indices have no ticks; leave the note that the first load wrote */
    }
  };

  const refreshChart = async () => {
    if (!state.selected || page !== state) return;
    const symbol = state.selected;
    const seq = state.detailSeq;
    const chart = document.getElementById("rt-chart");
    if (!chart) return;
    try {
      const line = await api(`/api/realtime/intraday/${encodeURIComponent(symbol)}`);
      if (seq !== state.detailSeq || page !== state) return;
      const row = state.book.get(symbol);
      intradayLine(chart, records(line), { prevClose: row?.prev_close });
    } catch {
      /* keep the last chart */
    }
  };

  const armLive = () => {
    stopTimers();
    if (!state.session?.live && state.session?.state !== "break") return;
    later(() => void refreshDetail(), 3000);
    later(() => void refreshChart(), 15000);
    later(() => void loadBoard({ quiet: true }), 15000);
  };

  const watch = () => {
    haltStream = true;
    if (stream) stream.close();
    stream = null;
    haltStream = false;
    state.book.clear();
    state.lasts.clear();
    state.primed = false;
    paintWatch();
    if (!state.symbols.length) {
      if (!state.selected) {
        const host = document.getElementById("rt-detail");
        if (host) host.innerHTML = `<p class="muted">${tr("从自选或排行里选一只证券。", "Pick a symbol from the watchlist or the ranking.")}</p>`;
      }
      return;
    }
    const params = new URLSearchParams({ symbols: joinSymbols(state.symbols) });
    if (token) params.set("token", token);
    stream = new EventSource(`/api/stream/realtime?${params}`);
    stream.onmessage = (event) => {
      if (page !== state) return;
      const payload = JSON.parse(event.data);
      mergeFrame(state.book, payload);
      paintSession(payload.session);
      if (!state.primed) {
        state.primed = true;
        state.symbols = resolveWatchlist(state.symbols, payload);
        remember(state.symbols);
        if (!state.selected) {
          const first = records(payload)[0]?.symbol || state.symbols[0];
          if (first) void loadDetail(first);
        } else {
          paintWatch(payload.missing ? Object.keys(payload.missing) : []);
        }
        armLive();
        paintRanking();
      }
      paintWatch(payload.missing ? Object.keys(payload.missing) : []);
      if (state.selected && state.book.has(state.selected)) {
        const row = { ...state.book.get(state.selected) };
        const last = document.querySelector("#rt-detail .rt-last");
        if (last) {
          last.className = `rt-last ${tone(row.change)}`;
          last.innerHTML = `<strong>${px(row.last)}</strong><span>${signed(row.change)}　${pct(row.pct_change)}</span>`;
        }
      }
    };
    stream.addEventListener("end", () => {
      haltStream = true;
      if (stream) stream.close();
      stream = null;
      stopTimers();
    });
    stream.addEventListener("error", (event) => {
      if (page !== state || haltStream) return;
      haltStream = true;
      if (stream) stream.close();
      stream = null;
      const detail = event.data ? JSON.parse(event.data).detail : "";
      noteWatch(detail || tr("行情推送中断，改为逐只读取。", "The quote stream stopped; reading symbols one by one."), true);
      void recoverWatch();
    });
  };

  const paintRanking = () => {
    const out = document.getElementById("rt-board-out");
    if (!out || !state.ranking.length) return;
    out.innerHTML = rankingTable(state.ranking, watchSet(), state.selected, esc);
  };

  const loadBoard = async ({ quiet } = {}) => {
    const seq = ++state.boardSeq;
    const out = document.getElementById("rt-board-out");
    const meta = document.getElementById("rt-board-meta");
    if (!out) return;
    if (!quiet) {
      out.innerHTML = `<p class="muted">${tr("正在读取排行…当天第一次可能要先取全市场证券表，大约一分钟。", "Loading ranking… the first time each day it may have to fetch the full listing, about a minute.")}</p>`;
    }
    const params = new URLSearchParams({
      board: state.board,
      sort: state.sort,
      descending: String(state.descending),
      top: String(BOARD_TOP),
    });
    try {
      const payload = await api(`/api/realtime/market?${params}`);
      if (seq !== state.boardSeq || page !== state) return;
      paintSession(payload.session);
      state.ranking = records(payload);
      if (meta) meta.textContent = sessionLine(payload.session);
      paintRanking();
    } catch (err) {
      if (seq !== state.boardSeq || page !== state) return;
      if (!quiet) out.innerHTML = `<p class="panel-note err">${esc(err.message)}</p>`;
    }
  };

  const setSymbols = (next) => {
    state.symbols = next;
    remember(next);
    if (state.selected && !watchSet().has(state.selected) && !state.book.has(state.selected)) {
      // keep a ranking selection even if it is not on the watchlist
    }
    watch();
  };

  const noteWatch = (text, err = false) => {
    const note = document.getElementById("rt-watch-note");
    if (!note) return;
    note.textContent = text;
    note.classList.toggle("err", err);
  };

  const add = async (raw) => {
    const incoming = parseSymbols(raw);
    if (!incoming.length) return;
    if (state.symbols.length >= MAX_SYMBOLS) {
      noteWatch(tr(`自选最多 ${MAX_SYMBOLS} 只。`, `The watchlist holds at most ${MAX_SYMBOLS} symbols.`), true);
      return;
    }
    try {
      const payload = await api(`/api/realtime/quote?symbols=${encodeURIComponent(incoming.join(","))}`);
      if (page !== state) return;
      const rows = records(payload);
      const missing = Object.keys(payload.missing || {});
      if (!rows.length) {
        noteWatch(missing.length ? tr(`取不到：${missing.join("、")}`, `Not answered: ${missing.join(", ")}`) : tr("没有找到这只证券。", "No such symbol."), true);
        return;
      }
      const next = addSymbols(state.symbols, rows.map((row) => row.symbol).join(","));
      setSymbols(next);
      paintRanking();
      void loadDetail(rows[0].symbol);
      if (missing.length) noteWatch(tr(`取不到：${missing.join("、")}`, `Not answered: ${missing.join(", ")}`), true);
      const input = document.getElementById("rt-symbol");
      if (input) input.value = "";
    } catch (err) {
      if (page !== state) return;
      noteWatch(err.message, true);
    }
  };

  const recoverWatch = async () => {
    const missing = [];
    for (const token of [...state.symbols]) {
      if (page !== state) return;
      try {
        const payload = await api(`/api/realtime/quote?symbols=${encodeURIComponent(token)}`);
        paintSession(payload.session);
        const row = records(payload)[0];
        if (row) state.book.set(row.symbol, row);
        else missing.push(token);
      } catch {
        missing.push(token);
      }
    }
    if (page !== state) return;
    paintWatch(missing);
    if (!state.selected) {
      const first = [...state.book.keys()][0];
      if (first) void loadDetail(first);
    }
  };

  root.addEventListener("submit", (event) => {
    if (event.target.id !== "rt-add") return;
    event.preventDefault();
    add(document.getElementById("rt-symbol")?.value || "");
  });

  root.addEventListener("click", (event) => {
    const remove = event.target.closest("[data-remove]");
    if (remove) {
      event.preventDefault();
      const token = remove.dataset.remove;
      const row = [...state.book.values()].find((r) => r.symbol === token);
      const next = removeSymbol(state.symbols, token);
      const gone = row?.symbol || token;
      setSymbols(next);
      paintRanking();
      if (state.selected === gone || state.selected === token) {
        const fallback = next[0] || null;
        if (fallback) void loadDetail(fallback);
        else {
          state.selected = null;
          const host = document.getElementById("rt-detail");
          if (host) host.innerHTML = `<p class="muted">${tr("从自选或排行里选一只证券。", "Pick a symbol from the watchlist or the ranking.")}</p>`;
        }
      }
      return;
    }
    const addBtn = event.target.closest("[data-add]");
    if (addBtn) {
      event.preventDefault();
      event.stopPropagation();
      add(addBtn.dataset.add);
      return;
    }
    const pick = event.target.closest("[data-symbol]");
    if (pick?.dataset.symbol) {
      void loadDetail(pick.dataset.symbol);
      return;
    }
    const board = event.target.closest("[data-board]");
    if (board) {
      state.board = board.dataset.board;
      root.querySelectorAll("[data-board]").forEach((el) => el.classList.toggle("on", el.dataset.board === state.board));
      void loadBoard();
      return;
    }
    const sort = event.target.closest("[data-sort]");
    if (sort) {
      const [column, desc] = sort.dataset.sort.split(":");
      state.sort = column;
      state.descending = desc === "1";
      root.querySelectorAll("[data-sort]").forEach((el) => el.classList.toggle("on", el === sort));
      void loadBoard();
      return;
    }
    if (event.target.closest("#rt-board-refresh")) void loadBoard();
  });

  watch();
  void loadBoard();
}
