import assert from "node:assert/strict";
import test from "node:test";

import { columnLabel } from "../src/columns.js";
import { setLang } from "../src/i18n.js";
import { checkMarkup, checkText, findingText } from "../src/quality-model.js";
import { dailyGroupText } from "../src/ops-today.js";

test("known checks and columns read in the page language", () => {
  setLang("zh");
  assert.equal(checkText("daily_bars_turnover_repair"), "日线成交额修复");
  assert.equal(checkText("not_a_real_check"), "not_a_real_check");
  assert.match(checkMarkup("daily_bars_turnover_repair"), /日线成交额修复/);
  assert.equal(columnLabel("pre_close"), "昨收");
  assert.equal(columnLabel("mystery_col"), "mystery_col");
  assert.equal(dailyGroupText("core"), "核心");
  assert.match(findingText("turnover repair over 1990-12-19..2005-02-23: replaced 41 of 4859 stock row(s) with unusable turnover"), /替换了 4859 行里成交额不可用的 41 行/);
  assert.equal(checkText("daily_bars_turnover_unit"), "日线成交额单位不一致");
  assert.match(findingText("source=baostock: 200 traded row(s) across 1 symbol(s) have turnover and volume on different units (1992-01-31..1992-11-30); stock rows can be replaced with `cne repair bar-turnover --start ... --end ... --apply`"), /成交额和成交量单位不一致/);
  setLang("en");
  assert.equal(checkText("daily_bars_turnover_repair"), "Daily bars turnover repair");
  assert.equal(columnLabel("pre_close"), "Prev close");
  assert.equal(dailyGroupText("core"), "Core");
  assert.equal(findingText("2 day(s) asked about came back empty"), "2 day(s) asked about came back empty");
  setLang("zh");
});
