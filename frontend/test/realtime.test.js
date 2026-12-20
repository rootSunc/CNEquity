import assert from "node:assert/strict";
import test from "node:test";

import { mergeFrame, records, stateText } from "../src/realtime-model.js";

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
