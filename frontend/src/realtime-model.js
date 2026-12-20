// The realtime page's pure parts: payload rows, stream merging, the session line.
import { tr } from "./i18n.js";

export function stateText(session) {
  const names = {
    pre_open: tr("未开盘", "Before the open"),
    call_auction: tr("集合竞价", "Opening auction"),
    continuous: tr("交易中", "Trading"),
    break: tr("午间休市", "Lunch break"),
    closing_auction: tr("收盘竞价", "Closing auction"),
    closed: tr("已收盘", "Closed"),
    non_trading_day: tr("休市", "Market closed"),
  };
  const state = names[session.state] || session.state;
  return session.live
    ? tr(`${session.date} ${state}`, `${session.date} ${state}`)
    : tr(`${session.date} ${state}：以下是该交易日的最后价格，不是实时价格`, `${session.date} ${state}: these are that session's last prices, not live ones`);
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
