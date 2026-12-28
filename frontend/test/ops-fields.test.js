import assert from "node:assert/strict";
import test from "node:test";
import { dailyGapPreview, fieldProblems, jobNextStep } from "../src/ops.js";

test("gap repair requires both dates and preserves unresolved instrument-days", () => {
  const params = { dataset: "daily_bars", start: "2026-10-01", end: "2026-10-15", outstanding: true };
  assert.deepEqual(fieldProblems("backfill.run", params), []);
  assert.match(dailyGapPreview(JSON.stringify({ scope: "outstanding", outstanding: 7, symbols: ["920023.BJ", "920000.BJ"] })), /2 只证券的 7 个缺失证券日/);
  assert.match(dailyGapPreview(JSON.stringify({ scope: "outstanding", outstanding: 0 })), /无待补/);
  for (const change of [{ dataset: "index_bars" }, { start: "" }, { end: "" }, { symbols: ["920023.BJ"] }]) {
    assert.ok(fieldProblems("backfill.run", { ...params, ...change }).some((p) => p.blocking));
  }
  const summary = { outstanding: { before: 7, filled: 6, still_owed: 1 }, gap_sample: [{ symbol: "920023.BJ", trade_date: "2026-12-07" }] };
  const next = jobNextStep({ op: "backfill.run", state: "partial", result: { summary } });
  assert.match(next, /已解决 6 个，仍待补 1 个/);
  assert.match(next, /920023.BJ 2026-12-07/);
});

test("a start after the end or a future trade date blocks the preview", () => {
  const range = fieldProblems("backfill.run", { dataset: "daily_bars", start: "2026-11-06", end: "2026-11-01" }, { today: "2026-11-09" });
  assert.equal(range.length, 1);
  assert.equal(range[0].blocking, true);
  assert.match(range[0].text, /晚于终点/);
  const future = fieldProblems("daily.full", { trade_date: "2026-11-12" }, { today: "2026-11-09" });
  assert.equal(future[0].blocking, true);
  assert.deepEqual(fieldProblems("daily.full", { trade_date: "2026-11-06" }, { today: "2026-11-09" }), []);
});

test("an old start on a snapshot dataset warns without blocking", () => {
  const facts = new Map([["hot_rank", { history_mode: "snapshot_only" }], ["daily_bars", { history_mode: "by_date" }]]);
  const snapshot = fieldProblems("backfill.run", { dataset: "hot_rank", start: "2026-10-01" }, { today: "2026-11-09", facts });
  assert.equal(snapshot.length, 1);
  assert.equal(snapshot[0].blocking, false);
  assert.match(snapshot[0].text, /快照数据集/);
  assert.deepEqual(fieldProblems("backfill.run", { dataset: "daily_bars", start: "2026-10-01" }, { today: "2026-11-09", facts }), []);
  const later = fieldProblems("backfill.run", { dataset: "daily_bars", end: "2026-12-01" }, { today: "2026-11-09", facts });
  assert.equal(later[0].blocking, false);
});
