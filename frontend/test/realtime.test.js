import assert from "node:assert/strict";
import test from "node:test";

import { setLang } from "../src/i18n.js";
import {
  addSymbols,
  big,
  bookLevels,
  mergeFrame,
  parseSymbols,
  pct,
  records,
  resolveWatchlist,
  sessionLine,
  sessionName,
  sessionTone,
  signed,
  stateText,
} from "../src/realtime-model.js";

const frame = (rows) => ({ columns: ["symbol", "last"], rows });

test("records keys rows by the payload's columns", () => {
  assert.deepEqual(records(frame([["600519.SH", 1516.44]])), [{ symbol: "600519.SH", last: 1516.44 }]);
});

test("a stream frame replaces only the rows it carries, in first-seen order", () => {
  const book = new Map();
  mergeFrame(book, frame([["600519.SH", 1], ["000001.SZ", 2]]));
  mergeFrame(book, frame([["600519.SH", 3]]));
  assert.deepEqual([...book.values()], [{ symbol: "600519.SH", last: 3 }, { symbol: "000001.SZ", last: 2 }]);
});

test("a session that is not live says the prices are not live", () => {
  assert.match(stateText({ date: "2026-12-18", state: "closed", live: false }), /不是实时价格|not live/);
  assert.doesNotMatch(stateText({ date: "2026-12-18", state: "continuous", live: true }), /不是实时价格|not live/);
});

test("session names cover the states the quote API actually returns", () => {
  setLang("zh");
  assert.equal(sessionName("opening_auction"), "集合竞价");
  assert.equal(sessionName("non_trading_day"), "休市");
  assert.equal(sessionTone({ live: true, state: "continuous" }), "live");
  assert.equal(sessionTone({ live: false, state: "non_trading_day" }), "closed");
  assert.match(sessionLine({ date: "2026-12-18", state: "non_trading_day", live: false }), /收盘价/);
  assert.doesNotMatch(sessionLine({ date: "2026-12-18", state: "continuous", live: true }), /收盘价/);
});

test("big shortens volumes and amounts in each language", () => {
  setLang("en");
  assert.deepEqual([big(4.23e8), big(5.044e9), big(3_347_000), big(12_345), big(800), big(null)], ["423M", "5.04B", "3.35M", "12.3K", "800", "–"]);
  setLang("zh");
  assert.deepEqual([big(4.23e8), big(3_347_000), big(800)], ["4.23亿", "334.7万", "800"]);
});

test("parseSymbols accepts commas, Chinese commas and spaces, and drops repeats", () => {
  assert.deepEqual(parseSymbols("600519，茅台 000001.SH,600519"), ["600519", "茅台", "000001.SH"]);
  assert.deepEqual(addSymbols(["600519.SH"], "000001.SZ, 600519.SH"), ["600519.SH", "000001.SZ"]);
});

test("resolveWatchlist stores the answered codes and keeps unanswered tokens", () => {
  const payload = {
    columns: ["symbol", "name"],
    rows: [["600519.SH", "贵州茅台"], ["000001.SH", "上证指数"]],
    missing: { 不存在: "unknown" },
  };
  assert.deepEqual(resolveWatchlist(["茅台", "不存在", "000001.SH"], payload), ["600519.SH", "不存在", "000001.SH"]);
});

test("pct and signed mark a rise with a plus", () => {
  assert.equal(pct(2.02), "+2.02%");
  assert.equal(pct(-0.84), "-0.84%");
  assert.equal(signed(30.04), "+30.04");
  assert.equal(pct(null), "–");
});

test("bookLevels lists asks from 5 to 1, then bids from 1 to 5", () => {
  const row = { ask5: 5, ask1: 1, bid1: 0.9, bid5: 0.5, ask_vol1: 10, bid_vol1: 20 };
  const levels = bookLevels(row);
  assert.equal(levels[0].side, "ask");
  assert.equal(levels[0].level, 5);
  assert.equal(levels[4].price, 1);
  assert.equal(levels[5].side, "bid");
  assert.equal(levels[5].price, 0.9);
  assert.equal(bookLevels({ last: 1 }), null);
});
