// Readable names for audit checks. Unknown ids stay as the code so a new
// check is never hidden behind a guessed title.
import { getLang, tr } from "./i18n.js";

export function checkText(id) {
  const name = {
    adj_close_discontinuity: tr("复权收盘不连续", "Adjusted close discontinuity"),
    adj_factor_arbitration: tr("复权因子裁定", "Adjustment factor arbitration"),
    adj_factor_coverage: tr("复权因子覆盖", "Adjustment factor coverage"),
    adj_factor_fund_payout_unadjusted: tr("基金分红未复权", "Fund payout left unadjusted"),
    adj_factor_source_unavailable: tr("复权因子来源不可用", "Adjustment factor source unavailable"),
    adjustment_explained_by_share_structure: tr("复权可由股本变动解释", "Adjustment explained by share structure"),
    backfill_empty_days: tr("回填空日", "Backfill empty days"),
    backfill_units_staged: tr("回填已暂存", "Backfill units staged"),
    backup_coverage_gap: tr("备份覆盖缺口", "Backup coverage gap"),
    backup_missing_for_date: tr("缺当日备份", "Backup missing for the date"),
    balance_sheet_identity: tr("资产负债表恒等式", "Balance sheet identity"),
    calendar_forward_coverage: tr("交易日历前瞻覆盖", "Calendar forward coverage"),
    compact_skipped: tr("合并被跳过", "Compact skipped"),
    daily_bars_arbitration: tr("日线裁定", "Daily bars arbitration"),
    daily_bars_baostock_gapfill: tr("日线 Baostock 补缺", "Daily bars Baostock gap fill"),
    daily_bars_calendar_missing_day: tr("日线缺交易日", "Daily bars missing a session"),
    daily_bars_calendar_orphan: tr("日线落在非交易日", "Daily bars on a non-session"),
    daily_bars_close_mismatch: tr("日线收盘价不一致", "Daily bars close mismatch"),
    daily_bars_exchange_dayk_gapfill: tr("日线交易所日 K 补缺", "Daily bars exchange gap fill"),
    daily_bars_gapfill_incomplete: tr("日线补缺未完成", "Daily bars gap fill incomplete"),
    daily_bars_interior_gap: tr("日线中间缺口", "Daily bars interior gap"),
    daily_bars_sina_source_empty: tr("日线新浪源为空", "Daily bars Sina source empty"),
    daily_bars_source_ownership: tr("日线来源归属", "Daily bars source ownership"),
    daily_bars_suspension_evidence: tr("日线停牌证据", "Daily bars suspension evidence"),
    daily_bars_ths_gapfill: tr("日线同花顺补缺", "Daily bars THS gap fill"),
    daily_bars_turnover_repair: tr("日线成交额修复", "Daily bars turnover repair"),
    daily_bars_turnover_repair_skipped: tr("日线成交额修复跳过", "Daily bars turnover repair skipped"),
    daily_bars_turnover_repair_stopped: tr("日线成交额修复停止", "Daily bars turnover repair stopped"),
    daily_bars_turnover_unit: tr("日线成交额单位不一致", "Daily bars turnover unit mismatch"),
    daily_bars_zero_amount: tr("日线成交额为零", "Daily bars zero turnover"),
    daily_bars_unknown_missing_symbols: tr("日线未知缺失代码", "Daily bars unknown missing symbols"),
    daily_series_gap: tr("日更序列缺口", "Daily series gap"),
    derivative_contracts_missing: tr("衍生品合约缺失", "Derivative contracts missing"),
    exists: tr("数据集存在", "Dataset exists"),
    fallback_source_incomplete: tr("备用来源不完整", "Fallback source incomplete"),
    financial_statement_peer: tr("财报对照", "Financial statement peer"),
    futures_exchange_missing: tr("期货交易所缺失", "Futures exchange missing"),
    futures_exchange_session_gap: tr("期货交易所交易日缺口", "Futures exchange session gap"),
    futures_exchange_sessions_lost: tr("期货交易日已记丢失", "Futures sessions recorded lost"),
    futures_row_rejected: tr("期货行被拒", "Futures row rejected"),
    futures_unknown_product: tr("期货未知品种", "Unknown futures product"),
    index_bars_calendar_coverage: tr("指数行情日历覆盖", "Index bars calendar coverage"),
    macro_indicator_stale: tr("宏观指标落后", "Macro indicator stale"),
    macro_source_units_failed: tr("宏观来源取数失败", "Macro source units failed"),
    missing_corporate_action: tr("缺公司行为", "Missing corporate action"),
    mock_source: tr("样例来源", "Mock source"),
    no_comparable_rows: tr("没有可对照的行", "No comparable rows"),
    no_pk_overlap: tr("主键无交集", "No primary-key overlap"),
    no_snapshot: tr("没有快照", "No snapshot"),
    non_empty: tr("数据集非空", "Dataset not empty"),
    null_close: tr("收盘价为空", "Null close"),
    pk_unique: tr("主键唯一", "Primary key unique"),
    planner_empty_answer: tr("规划器空答复", "Planner empty answer"),
    planner_recheck: tr("规划器复查", "Planner recheck"),
    quality_checks_skipped: tr("质量检查被跳过", "Quality checks skipped"),
    required_non_null: tr("必填列为空", "Required column is null"),
    row_count: tr("行数", "Row count"),
    schema_contract: tr("字段契约", "Schema contract"),
    share_structure_vendor_mismatch: tr("股本与行情商不一致", "Share structure vendor mismatch"),
    stale: tr("数据落后", "Stale data"),
    unregistered_source: tr("未登记来源", "Unregistered source"),
    untraded_instruments: tr("无成交证券", "Untraded instruments"),
  }[id];
  return name || String(id ?? "");
}

export function checkMarkup(id) {
  const code = String(id ?? "");
  const name = checkText(code);
  if (!code || name === code) return `<code>${code}</code>`;
  return `<span class="check-label" title="${code}">${name}</span>`;
}

const FINDING_RULES = [
  [/^turnover repair over (\S+)\.\.(\S+): replaced (\d+) of (\d+) stock row\(s\) with unusable turnover$/,
    (m) => tr(`${m[1]} 至 ${m[2]}：替换了 ${m[4]} 行里成交额不可用的 ${m[3]} 行`, `${m[1]} to ${m[2]}: replaced ${m[3]} of ${m[4]} stock rows with unusable turnover`)],
  [/^turnover repair left (\d+) row\(s\) whose prices disagree with baostock, (\d+) row\(s\) without a usable replacement, and (\d+) failed symbol request\(s\)$/,
    (m) => tr(`留下 ${m[1]} 行价格与 Baostock 不一致，${m[2]} 行没有可用替换，${m[3]} 次代码请求失败`, `Left ${m[1]} rows whose prices disagree with Baostock, ${m[2]} without a usable replacement, and ${m[3]} failed symbol requests`)],
  [/^(\d+) backfill unit\(s\) staged$/,
    (m) => tr(`已暂存 ${m[1]} 个回填单元`, `${m[1]} backfill units staged`)],
  [/^(\d+) day\(s\) asked about came back empty$/,
    (m) => tr(`问过的 ${m[1]} 天返回空`, `${m[1]} asked days came back empty`)],
  [/^(\d+) day\(s\) re-asked in a clean tail sweep$/,
    (m) => tr(`收尾复查重问了 ${m[1]} 天`, `${m[1]} days re-asked in a clean tail sweep`)],
  [/^(\d+) requested session\(s\) are missing daily macro series \((.+)\)$/,
    (m) => tr(`${m[1]} 个交易日缺少宏观日序列（${m[2]}）`, `${m[1]} sessions are missing daily macro series (${m[2]})`)],
  [/^(\d+) source\/indicator request\(s\) failed; successful units were staged$/,
    (m) => tr(`${m[1]} 个来源或指标请求失败；成功的单元已暂存`, `${m[1]} source or indicator requests failed; successful units were staged`)],
  [/^(\w+): (\w+) (\d{4}-\d{2}-\d{2}) had (\d+) row\(s\) that break the bar invariants; they were left out and the rest of the session written$/,
    (m) => tr(`${m[1]}：${m[2]} ${m[3]} 有 ${m[4]} 行不合规，已剔除，其余写入`, `${m[1]}: ${m[2]} ${m[3]} had ${m[4]} rows that break the bar invariants; they were left out and the rest written`)],
  [/^(\w+): (\w+) did not publish (\d{4}-\d{2}-\d{2})/,
    (m) => tr(`${m[1]}：${m[2]} 未发布 ${m[3]}`, `${m[1]}: ${m[2]} did not publish ${m[3]}`)],
  [/^(\w+): (\d+) trading day\(s\) returned no rows; they remain absent and will be retried on the next backfill$/,
    (m) => tr(`${m[1]}：${m[2]} 个交易日没有返回行，仍空着，下次回填再问`, `${m[1]}: ${m[2]} trading days returned no rows; they remain absent and will be retried`)],
  [/^baostock final fallback wrote (\d+) row\(s\) for (\d+) remaining symbol\(s\); empty=(\d+), failed=(\d+)$/,
    (m) => tr(`Baostock 兜底写入 ${m[1]} 行，覆盖剩余 ${m[2]} 只；空 ${m[3]}，失败 ${m[4]}`, `Baostock fallback wrote ${m[1]} rows for ${m[2]} remaining symbols; empty ${m[3]}, failed ${m[4]}`)],
  [/^THS final fallback wrote (\d+) row\(s\) for (\d+) remaining symbol\(s\); empty=(\d+), failed=(\d+)$/,
    (m) => tr(`同花顺兜底写入 ${m[1]} 行，覆盖剩余 ${m[2]} 只；空 ${m[3]}，失败 ${m[4]}`, `THS fallback wrote ${m[1]} rows for ${m[2]} remaining symbols; empty ${m[3]}, failed ${m[4]}`)],
  [/^exchange day k-lines staged (\d+) fund session\(s\) for (\d+) symbol\(s\)$/,
    (m) => tr(`交易所日 K 暂存了 ${m[2]} 只的 ${m[1]} 个基金交易日`, `Exchange day bars staged ${m[1]} fund sessions for ${m[2]} symbols`)],
  [/^multi-source gap-fill left (\d+) symbol×session key\(s\) unresolved over (\S+)\.\.(\S+)$/,
    (m) => tr(`${m[2]} 至 ${m[3]} 仍有 ${m[1]} 个证券交易日未补上`, `${m[2]} to ${m[3]}: ${m[1]} symbol-session keys remain unresolved`)],
  [/^daily_bars (\S+)\.\.(\S+): (\d+) interior symbol×session key\(s\) remain absent across (\d+) symbol\(s\)/,
    (m) => tr(`日线 ${m[1]} 至 ${m[2]}：${m[4]} 只仍缺 ${m[3]} 个中间证券交易日`, `Daily bars ${m[1]} to ${m[2]}: ${m[3]} interior keys remain absent across ${m[4]} symbols`)],
  [/^Sina returned an explicit empty payload for (\d+) symbol\(s\)/,
    (m) => tr(`新浪对 ${m[1]} 只明确返回空；要记为无数据，还需另一个独立来源同样为空`, `Sina returned an explicit empty payload for ${m[1]} symbols; a second independent empty source is required`)],
  [/^(\d+) absent key\(s\) confirmed as suspensions by baostock and recorded in trading_status$/,
    (m) => tr(`${m[1]} 个缺失键已由 Baostock 确认为停牌，并写入交易状态`, `${m[1]} absent keys confirmed as suspensions by Baostock`)],
  [/^daily_bars (\d{4}-\d{2}-\d{2}): (\d+) expected tip key\(s\) remain unknown after failover \(([^)]+)\)/,
    (m) => tr(`日线 ${m[1]}：切换来源后仍有 ${m[2]} 个应收键未知（${m[3]}）`, `Daily bars ${m[1]}: ${m[2]} expected tip keys remain unknown after failover (${m[3]})`)],
  [/^(\d+)\/(\d+) symbols without a TDX route failed to fetch from the fallback vendor \(e\.g\. ([^)]+)\)$/,
    (m) => tr(`${m[2]} 只里有 ${m[1]} 只没有通达信路由，备用来源也取失败（如 ${m[3]}）`, `${m[1]} of ${m[2]} symbols without a TDX route failed on the fallback vendor (e.g. ${m[3]})`)],
  [/^backup is missing (\d+) of (\d+) primary key\(s\); (\d+) key\(s\) are comparable; primary is also missing (\d+) backup key\(s\)$/,
    (m) => tr(`备份缺 ${m[2]} 个主键里的 ${m[1]} 个；可对照 ${m[3]} 个；主源也缺备份里的 ${m[4]} 个`, `Backup is missing ${m[1]} of ${m[2]} primary keys; ${m[3]} comparable; primary is also missing ${m[4]} backup keys`)],
  [/^No backup snapshot for (\S+) source=(\S+); primary rows available for comparison: (\d+)$/,
    (m) => tr(`${m[1]} 没有 ${m[2]} 的备份快照；主源可对照 ${m[3]} 行`, `No backup snapshot for ${m[1]} source=${m[2]}; ${m[3]} primary rows available`)],
  [/^Primary and backup returned no rows for the comparison window$/,
    () => tr("对照窗口里主源和备份都没有行", "Primary and backup returned no rows for the comparison window")],
  [/^source=(\S+): (\d+) traded row\(s\) across (\d+) symbol\(s\) have turnover and volume on different units \((\S+)\.\.(\S+)\)/,
    (m) => tr(`${m[1]}：${m[3]} 只共 ${m[2]} 行成交额和成交量单位不一致（${m[4]} 至 ${m[5]}）`, `${m[1]}: ${m[2]} traded rows across ${m[3]} symbols have turnover and volume on different units (${m[4]} to ${m[5]})`)],
  [/^source=(\S+): (\d+) traded row\(s\) across (\d+) symbol\(s\) have zero turnover \((\S+)\.\.(\S+)\)/,
    (m) => tr(`${m[1]}：${m[3]} 只共 ${m[2]} 行有成交但成交额为零（${m[4]} 至 ${m[5]}）`, `${m[1]}: ${m[2]} traded rows across ${m[3]} symbols have zero turnover (${m[4]} to ${m[5]})`)],
  [/^(\d+) symbol\(s\) carry (\d+) bar\(s\) with no volume and no turnover in the last year/,
    (m) => tr(`近一年有 ${m[1]} 只共 ${m[2]} 根没有成交量和成交额的 K 线`, `${m[1]} symbols carry ${m[2]} bars with no volume and no turnover in the last year`)],
];

export function findingText(message) {
  const raw = String(message ?? "").split("\n")[0].trim();
  if (!raw) return "";
  if (getLang() === "en") return raw;
  for (const [pattern, render] of FINDING_RULES) {
    const match = pattern.exec(raw);
    if (match) return render(match);
  }
  return raw;
}

export function findingMarkup(message) {
  const raw = String(message ?? "");
  const text = findingText(raw);
  if (!raw || text === raw.split("\n")[0].trim()) return escFinding(raw || "-");
  return `<span title="${escFinding(raw)}">${escFinding(text)}</span>`;
}

function escFinding(value) {
  return String(value ?? "").replace(/[&<>"]/g, (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[ch]));
}
