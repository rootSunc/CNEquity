// The realtime page's pure parts: payload rows, stream merging, the session line,
// and the watchlist / ranking labels the page draws from.
import { tr } from "./i18n.js";

/** MCP quote cap; the page uses the same ceiling so a watchlist cannot outrun it. */
export const MAX_SYMBOLS = 80;

export const BOARDS = ["all", "sh", "sz", "bj", "main", "chinext", "star", "etf", "cb"];

/** Ranking presets: column and whether the largest value comes first. */
export const SORTS = [
  ["pct_change", true],
  ["pct_change", false],
  ["amount", true],
  ["turnover_rate", true],
  ["volume_ratio", true],
  ["total_mcap", true],
];

export function sessionName(state) {
  return (
    {
      pre_open: tr("未开盘", "Before the open"),
      opening_auction: tr("集合竞价", "Opening auction"),
      call_auction: tr("集合竞价", "Opening auction"),
      pre_market: tr("盘前", "Pre-market"),
      continuous: tr("交易中", "Trading"),
      break: tr("午间休市", "Lunch break"),
      closing_auction: tr("收盘竞价", "Closing auction"),
      post_market: tr("盘后", "After hours"),
      closed: tr("已收盘", "Closed"),
      non_trading_day: tr("休市", "Market closed"),
    }[state] || state
  );
}

/** live / break / closed — weekend last prices are a status, not an error. */
export function sessionTone(session) {
  if (!session) return "muted";
  if (session.live) return "live";
  if (session.state === "break") return "break";
  return "closed";
}

/** Short heading line: date, state, and whether the prices can still move. */
export function sessionLine(session) {
  if (!session) return "…";
  const name = sessionName(session.state);
  if (session.live) return tr(`${session.date} ${name}`, `${session.date} ${name}`);
  if (session.state === "break") {
    return tr(`${session.date} ${name}，价格暂停变动`, `${session.date} ${name}; prices are paused`);
  }
  return tr(
    `${session.date} ${name} · 显示该日收盘价`,
    `${session.date} ${name} · last session's close`,
  );
}

export function stateText(session) {
  const state = sessionName(session.state);
  return session.live
    ? tr(`${session.date} ${state}`, `${session.date} ${state}`)
    : tr(`${session.date} ${state}：以下是该交易日的最后价格，不是实时价格`, `${session.date} ${state}: these are that session's last prices, not live ones`);
}

export function boardName(board) {
  return (
    {
      all: tr("全部", "All"),
      sh: tr("沪市", "Shanghai"),
      sz: tr("深市", "Shenzhen"),
      bj: tr("北交所", "Beijing"),
      main: tr("主板", "Main board"),
      chinext: tr("创业板", "ChiNext"),
      star: tr("科创板", "STAR"),
      etf: tr("ETF", "ETF"),
      cb: tr("可转债", "Convertible bonds"),
    }[board] || board
  );
}

export function sortName(column, descending) {
  if (column === "pct_change") return descending ? tr("涨幅", "Gainers") : tr("跌幅", "Losers");
  return (
    {
      amount: tr("成交额", "Turnover"),
      turnover_rate: tr("换手率", "Turnover rate"),
      volume_ratio: tr("量比", "Volume ratio"),
      total_mcap: tr("总市值", "Market cap"),
    }[column] || column
  );
}

/** Split a typed list on commas, Chinese commas, or spaces; drop repeats; cap at 80. */
export function parseSymbols(value) {
  const seen = new Set();
  const out = [];
  for (const part of String(value || "").replace(/，/g, ",").split(/[,\s]+/)) {
    const token = part.trim();
    if (!token) continue;
    const key = token.toUpperCase();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(token);
    if (out.length >= MAX_SYMBOLS) break;
  }
  return out;
}

export function joinSymbols(list) {
  return list.join(",");
}

export function addSymbols(list, raw) {
  return parseSymbols([...list, ...parseSymbols(raw)].join(","));
}

export function removeSymbol(list, token) {
  const key = String(token || "").toUpperCase();
  return list.filter((item) => item.toUpperCase() !== key);
}

/** Rows of a payload as objects keyed by its columns. */
export function records(payload) {
  return payload.rows.map((row) => Object.fromEntries(payload.columns.map((c, i) => [c, row[i]])));
}

/** Merge a stream frame's changed rows into *book* (symbol → record), keeping order. */
export function mergeFrame(book, payload) {
  for (const row of records(payload)) book.set(row.symbol, row);
  return book;
}

/**
 * After the first full quote frame, replace typed names with the codes the
 * vendor answered, and keep tokens that were not answered so they can be removed.
 */
export function resolveWatchlist(asked, payload) {
  const rows = records(payload);
  const missing = new Set(Object.keys(payload.missing || {}));
  const next = [];
  let i = 0;
  for (const token of asked) {
    if (missing.has(token)) {
      next.push(token);
      continue;
    }
    const row = rows[i++];
    next.push(row?.symbol || token);
  }
  return parseSymbols(next.join(","));
}

/** 4.23亿 / 4.23B: a volume or amount short enough for a table cell or an axis. */
export function big(v) {
  if (v === null || v === undefined) return "–";
  const n = Number(v);
  const a = Math.abs(n);
  if (a >= 1e8) return tr(`${(n / 1e8).toFixed(2)}亿`, a >= 1e9 ? `${(n / 1e9).toFixed(2)}B` : `${(n / 1e6).toFixed(0)}M`);
  if (a >= 1e4) return tr(`${(n / 1e4).toFixed(1)}万`, a >= 1e6 ? `${(n / 1e6).toFixed(2)}M` : `${(n / 1e3).toFixed(1)}K`);
  return String(n);
}

export function px(v, digits = 2) {
  return v === null || v === undefined || Number.isNaN(Number(v)) ? "–" : Number(v).toFixed(digits);
}

export function signed(v, digits = 2) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "–";
  const n = Number(v);
  return `${n > 0 ? "+" : ""}${n.toFixed(digits)}`;
}

export function pct(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "–";
  const n = Number(v);
  return `${n > 0 ? "+" : ""}${n.toFixed(2)}%`;
}

export function tone(v) {
  return v > 0 ? "rt-up" : v < 0 ? "rt-down" : "";
}

export function hhmmss(t) {
  return t ? String(t).slice(11, 19) : "–";
}

/** Five-level book, asks 5→1 then bids 1→5. Null when the quote has no depth. */
export function bookLevels(row) {
  if (!row) return null;
  const has = [1, 2, 3, 4, 5].some((i) => row[`bid${i}`] != null || row[`ask${i}`] != null);
  if (!has) return null;
  const asks = [5, 4, 3, 2, 1].map((level) => ({
    side: "ask",
    level,
    price: row[`ask${level}`],
    volume: row[`ask_vol${level}`],
  }));
  const bids = [1, 2, 3, 4, 5].map((level) => ({
    side: "bid",
    level,
    price: row[`bid${level}`],
    volume: row[`bid_vol${level}`],
  }));
  return [...asks, ...bids];
}
