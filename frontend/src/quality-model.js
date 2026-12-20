// Readable names for audit checks. Unknown ids stay as the code so a new
// check is never hidden behind a guessed title.
import { tr } from "./i18n.js";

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
