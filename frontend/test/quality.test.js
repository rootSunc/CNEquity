import assert from "node:assert/strict";
import test from "node:test";

import { columnLabel } from "../src/columns.js";
import { setLang } from "../src/i18n.js";
import { checkMarkup, checkText } from "../src/quality-model.js";
import { dailyGroupText } from "../src/ops-today.js";

test("known checks and columns read in the page language", () => {
  setLang("zh");
  assert.equal(checkText("daily_bars_turnover_repair"), "日线成交额修复");
  assert.equal(checkText("not_a_real_check"), "not_a_real_check");
  assert.match(checkMarkup("daily_bars_turnover_repair"), /日线成交额修复/);
  assert.equal(columnLabel("pre_close"), "昨收");
  assert.equal(columnLabel("mystery_col"), "mystery_col");
  assert.equal(dailyGroupText("core"), "核心");
  setLang("en");
  assert.equal(checkText("daily_bars_turnover_repair"), "Daily bars turnover repair");
  assert.equal(columnLabel("pre_close"), "Prev close");
  assert.equal(dailyGroupText("core"), "Core");
  setLang("zh");
});
