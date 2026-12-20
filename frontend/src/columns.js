// Column headers for the dataset browser. The code stays in the title so a
// query or export still names the field the lake stores.
import { tr } from "./i18n.js";

export function columnLabel(column) {
  return (
    {
      symbol: tr("代码", "Symbol"),
      name: tr("名称", "Name"),
      trade_date: tr("交易日", "Trade date"),
      trade_time: tr("时间", "Time"),
      minute: tr("分钟", "Minute"),
      open: tr("开盘", "Open"),
      high: tr("最高", "High"),
      low: tr("最低", "Low"),
      close: tr("收盘", "Close"),
      pre_close: tr("昨收", "Prev close"),
      volume: tr("成交量", "Volume"),
      amount: tr("成交额", "Amount"),
      turnover: tr("换手", "Turnover"),
      turnover_rate: tr("换手率", "Turnover rate"),
      pct_change: tr("涨跌幅", "Change %"),
      change: tr("涨跌", "Change"),
      adj_factor: tr("复权因子", "Adj. factor"),
      exchange: tr("交易所", "Exchange"),
      list_date: tr("上市日", "List date"),
      delist_date: tr("退市日", "Delist date"),
      report_period: tr("报告期", "Report period"),
      announce_date: tr("公告日", "Announce date"),
      ann_date: tr("公告日", "Announce date"),
      end_date: tr("截止日", "End date"),
      start_date: tr("起始日", "Start date"),
      source: tr("来源", "Source"),
      data_version: tr("版本", "Version"),
      fetched_at: tr("取数时间", "Fetched at"),
    }[column] || column
  );
}
