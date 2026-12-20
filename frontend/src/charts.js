// ECharts, registered piece by piece rather than pulled in whole: the prebuilt
// bundle is 1.1MB and half of it is chart types this dashboard never draws.
import * as echarts from "echarts/core";
import { BarChart, CustomChart, HeatmapChart, LineChart } from "echarts/charts";
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
  VisualMapComponent,
} from "echarts/components";
import { CanvasRenderer } from "echarts/renderers";
import { ds, dsWithCode, getLang, statusText, tr } from "./i18n.js";
import { big } from "./realtime-model.js";

echarts.use([
  BarChart,
  CustomChart,
  HeatmapChart,
  LineChart,
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  TooltipComponent,
  VisualMapComponent,
  CanvasRenderer,
]);

const css = (name) =>
  getComputedStyle(document.documentElement).getPropertyValue(name).trim();

/** Chart-wide text and axis tokens, read from the page so both themes follow. */
function tokens() {
  return {
    ink: css("--fg"),
    muted: css("--muted"),
    line: css("--line"),
    surface: css("--card"),
    covered: css("--cell-covered"),
    gap: css("--cell-gap"),
    cadence: css("--cell-cadence"),
    outside: css("--cell-outside"),
    series: [1, 2, 3, 4, 5].map((i) => css(`--series-${i}`)),
    other: css("--series-other"),
    up: css("--error"),
    down: css("--fresh"),
  };
}

const charts = new Map();

/** The 640px breakpoint from styles.css, asked once instead of spelled out at
 * every chart that needs it: below it the rail collapses and the panels lose
 * their padding, so the axis gutter has to come down with them. */
const COMPACT = window.matchMedia("(max-width: 640px)");
const compact = () => COMPACT.matches;

/** Mount (or replace) a chart on *el*, keeping one instance per element.
 *
 * `build` is kept, not just the option it returns. The gutter is a function of
 * the breakpoint, and `chart.resize()` only re-lays out the option the chart
 * already holds — so a chart drawn wide keeps a 200px label gutter on a
 * phone-sized window until something else redraws it. */
function mount(el, build) {
  const existing = charts.get(el);
  if (existing) existing.chart.dispose();
  const chart = echarts.init(el, null, { renderer: "canvas" });
  chart.setOption(build());
  charts.set(el, { chart, build });
  return chart;
}

export function disposeAll() {
  for (const { chart } of charts.values()) chart.dispose();
  charts.clear();
}

window.addEventListener("resize", () => {
  for (const { chart } of charts.values()) chart.resize();
});

// Only on the transition, not on every resize frame: rebuilding is not free,
// and it has to be a replace rather than a merge — a merge would leave the
// compact axisLabel's `width` behind on the way back up — which resets the
// heatmap's dataZoom. Crossing the breakpoint is rare enough to pay that.
COMPACT.addEventListener("change", () => {
  for (const { chart, build } of charts.values()) chart.setOption(build(), true);
});

// --- coverage heatmap --------------------------------------------------------

// The cell alphabet the API sends, mapped to the codes visualMap pieces on.
const CELL_CODE = { " ": 0, "#": 1, ".": 2, "-": 4 };

/**
 * Dataset x trading-day coverage.
 *
 * `.` splits into two codes on the row's `gap_meaning`. The server decides
 * which. Whether a hole is a fault or the dataset's shape is a question about
 * fetch semantics and cadence, and that lives in the registry, not here.
 */
export function heatmap(el, data, onPick) {
  const t = tokens();
  const days = data.days;
  const rows = data.rows;
  const points = [];
  rows.forEach((row, y) => {
    [...row.cells].forEach((ch, x) => {
      let code = CELL_CODE[ch] ?? 0;
      if (code === 2 && row.gap_meaning === "cadence") code = 3;
      points.push([x, y, code]);
    });
  });

  const labels = {
    0: tr("覆盖区间外", "Outside the window"),
    1: tr("有分区覆盖", "Partition present"),
    2: tr("缺口（日更 by_date 源真的少了一天）", "Gap (a daily by_date source is missing a day)"),
    3: tr("属其形态的间隔（非日更，或 snapshot 无法诚实补全）", "Expected spacing (not daily, or a snapshot cannot be backfilled)"),
    4: tr("无分区（单文件 merge）", "No partition (single-file merge)"),
  };

  // Show ~90 days at a time however long the window is, so the cells keep a
  // legible size instead of collapsing into a smear.
  const windowEnd = 100;
  const windowStart = Math.max(0, 100 - (90 / Math.max(days.length, 1)) * 100);

  el.style.height = `${Math.max(220, rows.length * 20 + 96)}px`;
  const chart = mount(el, () => ({
    animation: false,
    grid: { left: compact() ? 118 : getLang() === "en" ? 210 : 168, right: compact() ? 8 : 20, top: 10, bottom: 62, containLabel: false },
    tooltip: {
      backgroundColor: t.surface,
      borderColor: t.line,
      borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 },
      formatter: (p) => {
        const row = rows[p.value[1]];
        const cadence = row.cadence_days > 1 ? `<br>${tr(`容忍 ${row.cadence_days} 天`, `Tolerance ${row.cadence_days} days`)}` : "";
        return `<b>${dsWithCode(row.dataset)}</b><br>${days[p.value[0]]}<br>${labels[p.value[2]]}`
          + `<br>${tr("粒度", "Grain")} ${row.granularity || "merge"}${cadence}`;
      },
    },
    xAxis: {
      type: "category",
      data: days,
      axisLine: { lineStyle: { color: t.line } },
      axisTick: { show: false },
      axisLabel: { color: t.muted, fontSize: 12, hideOverlap: true },
      splitArea: { show: false },
    },
    yAxis: {
      type: "category",
      // Rows arrive grouped by tier; the tag keeps the groups visible.
      data: rows.map((r) => (r.tier ? `${r.tier} ${ds(r.dataset)}` : ds(r.dataset))),
      inverse: true,
      axisLine: { show: false },
      axisTick: { show: false },
      axisLabel: compact()
        ? { color: t.muted, fontSize: 12, width: 105, overflow: "truncate" }
        : { color: t.muted, fontSize: 12 },
    },
    visualMap: {
      type: "piecewise",
      show: false,
      pieces: [
        { value: 0, color: t.outside },
        { value: 1, color: t.covered },
        { value: 2, color: t.gap },
        { value: 3, color: t.cadence },
        { value: 4, color: t.outside },
      ],
    },
    dataZoom: [
      { type: "inside", xAxisIndex: 0, start: windowStart, end: windowEnd },
      {
        type: "slider",
        xAxisIndex: 0,
        start: windowStart,
        end: windowEnd,
        height: 18,
        bottom: 14,
        borderColor: t.line,
        fillerColor: "transparent",
        handleStyle: { color: t.muted },
        textStyle: { color: t.muted, fontSize: 12 },
      },
    ],
    series: [
      {
        type: "heatmap",
        data: points,
        // 1px of surface between cells so adjacent states never bleed together.
        itemStyle: { borderColor: t.surface, borderWidth: 0.5 },
        progressive: 0,
      },
    ],
  }));
  if (onPick) {
    chart.off("click");
    chart.on("click", (point) => {
      const row = rows[point.value?.[1]];
      if (row?.dataset) onPick(row.dataset);
    });
  }
  return chart;
}

// --- provenance over time ----------------------------------------------------

// Bucket key for folded sources; the displayed name is translated separately.
const OTHER_SOURCE = "其他"; // i18n-ignore

/**
 * Source mix as it moved, stacked.
 *
 * Sources take colour slots by name, not by row count: a source that happens to
 * grow must not repaint the chart. Past five they fold into one neutral
 * "other" rather than cycling hues onto a sixth generated colour.
 */
export function provenanceSeries(el, data) {
  const t = tokens();
  const points = data.points;
  if (!points.length) {
    el.innerHTML = `<p class="muted">${tr("没有溯源度量。先跑 <code>cne stats rebuild</code>。", "No provenance metrics. Run <code>cne stats rebuild</code> first.")}</p>`;
    return null;
  }

  const periods = [...new Set(points.map((p) => p.period_start))].sort();
  const named = [...new Set(points.map((p) => p.source))].sort();
  const shown = named.slice(0, t.series.length);
  const folded = named.slice(t.series.length);
  const keys = folded.length ? [...shown, OTHER_SOURCE] : shown;
  const label = (key) => (key === OTHER_SOURCE ? tr("其他", "Other") : key);

  const bucket = new Map();
  for (const p of points) {
    const key = shown.includes(p.source) ? p.source : OTHER_SOURCE;
    bucket.set(`${p.period_start}|${key}`, (bucket.get(`${p.period_start}|${key}`) || 0) + p.row_count);
  }

  el.style.height = "230px";
  return mount(el, () => ({
    animation: false,
    grid: { left: 62, right: 16, top: 12, bottom: 48 },
    tooltip: {
      trigger: "axis",
      axisPointer: { type: "shadow" },
      backgroundColor: t.surface,
      borderColor: t.line,
      borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 },
      valueFormatter: (v) => (v ? tr(`${v.toLocaleString()} 行`, `${v.toLocaleString()} rows`) : "-"),
    },
    legend: {
      data: keys.map(label),
      bottom: 0,
      textStyle: { color: t.muted, fontSize: 12 },
      itemWidth: 10,
      itemHeight: 10,
      icon: "roundRect",
    },
    xAxis: {
      type: "category",
      data: periods,
      axisLine: { lineStyle: { color: t.line } },
      axisTick: { show: false },
      axisLabel: { color: t.muted, fontSize: 12, hideOverlap: true },
    },
    yAxis: {
      type: "value",
      splitLine: { lineStyle: { color: t.line } },
      axisLabel: {
        color: t.muted,
        fontSize: 12,
        formatter: (v) => (v >= 1e6 ? `${v / 1e6}M` : v >= 1e3 ? `${v / 1e3}k` : v),
      },
    },
    series: keys.map((key, i) => ({
      name: label(key),
      type: "bar",
      stack: "rows",
      color: key === OTHER_SOURCE ? t.other : t.series[i],
      // A hairline of the surface between stacked segments so adjacent hues never touch.
      itemStyle: { borderColor: t.surface, borderWidth: 0.5 },
      barMaxWidth: 40,
      data: periods.map((d) => bucket.get(`${d}|${key}`) || 0),
    })),
  }));
}

export function partitionSeries(el, rows, mode = "both") {
  const t = tokens();
  const points = (rows || []).filter((row) => row.period_start != null);
  if (!el) return null;
  if (!points.length) {
    el.innerHTML = `<p class="muted">${tr("没有分区体积。", "No partition sizes yet.")}</p>`;
    return null;
  }
  const labels = points.map((row) => String(row.period_start).slice(0, 10));
  const rowName = tr("行", "Rows");
  const byteName = tr("体积", "Size");
  const showRows = mode !== "bytes";
  const showBytes = mode !== "rows";
  el.style.height = "230px";
  const rowAxis = {
    type: "value",
    splitLine: { lineStyle: { color: t.line } },
    axisLabel: {
      color: t.muted,
      fontSize: 12,
      formatter: (v) => (v >= 1e6 ? `${v / 1e6}M` : v >= 1e3 ? `${v / 1e3}k` : v),
    },
  };
  const byteAxis = {
    type: "value",
    splitLine: { show: false },
    axisLabel: {
      color: t.muted,
      fontSize: 12,
      formatter: (v) => (v >= 1e9 ? `${v / 1e9}G` : v >= 1e6 ? `${v / 1e6}M` : v >= 1e3 ? `${v / 1e3}k` : v),
    },
  };
  const yAxis = [];
  const series = [];
  if (showRows) {
    yAxis.push(rowAxis);
    series.push({
      name: rowName,
      type: "bar",
      yAxisIndex: yAxis.length - 1,
      color: t.series[0],
      barMaxWidth: 18,
      data: points.map((row) => row.row_count || 0),
    });
  }
  if (showBytes) {
    yAxis.push(byteAxis);
    series.push({
      name: byteName,
      type: "line",
      yAxisIndex: yAxis.length - 1,
      color: t.series[1],
      showSymbol: false,
      data: points.map((row) => row.bytes || 0),
    });
  }
  return mount(el, () => ({
    animation: false,
    grid: { left: 62, right: showRows && showBytes ? 62 : 16, top: 16, bottom: 72 },
    tooltip: {
      trigger: "axis",
      backgroundColor: t.surface,
      borderColor: t.line,
      borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 },
    },
    legend: {
      data: [showRows ? rowName : "", showBytes ? byteName : ""].filter(Boolean),
      bottom: 0,
      textStyle: { color: t.muted, fontSize: 12 },
      itemWidth: 10,
      itemHeight: 10,
      icon: "roundRect",
    },
    dataZoom: [
      { type: "inside" },
      {
        type: "slider",
        bottom: 28,
        height: 16,
        borderColor: t.line,
        fillerColor: "transparent",
        handleStyle: { color: t.muted },
        textStyle: { color: t.muted, fontSize: 12 },
      },
    ],
    xAxis: {
      type: "category",
      data: labels,
      axisLine: { lineStyle: { color: t.line } },
      axisTick: { show: false },
      axisLabel: { color: t.muted, fontSize: 12, hideOverlap: true },
    },
    yAxis,
    series,
  }));
}

// --- run gantt ---------------------------------------------------------------

const BATCH_COLORS = {
  success: "--cell-covered",
  running: "--series-1",
  failed: "--cell-gap",
  stale: "--stale",
};

/**
 * One run's batches on a time axis, grouped into a lane per dataset.
 *
 * A batch that is still running has no `finished_at`, so its bar is drawn to
 * "now", which is what makes the chart readable while a job is in flight, and
 * why it is redrawn on every stream frame rather than only at the end.
 */
export function runGantt(el, detail) {
  const t = tokens();
  const batches = detail.batches.filter((b) => b.started_at);
  if (!batches.length) {
    el.innerHTML = `<p class="muted">${tr("这个 run 还没有 batch 记录。", "This run has no batches yet.")}</p>`;
    return null;
  }

  const lanes = [...new Set(batches.map((b) => b.dataset))].sort((a, b) => ds(a).localeCompare(ds(b), getLang() === "en" ? "en" : "zh"));
  const laneIndex = new Map(lanes.map((d, i) => [d, i]));
  const now = Date.now();
  const ms = (s) => (s ? new Date(s).getTime() : null);

  const data = batches.map((b) => {
    const start = ms(b.started_at);
    const end = ms(b.finished_at) ?? now;
    return {
      value: [laneIndex.get(b.dataset), start, end, b],
      itemStyle: {
        color: css(BATCH_COLORS[b.status] ?? "--empty"),
        // A retried batch is not the same event as a clean one; outline it
        // rather than hiding the retry in a tooltip nobody opens.
        borderColor: b.retry_count ? css("--stale") : "transparent",
        borderWidth: b.retry_count ? 0.5 : 0,
        // A stalled batch is still 'running' in the manifest but nothing is
        // moving; hatch it so it does not read as healthy progress.
        decal: b.stalled ? { symbol: "line", rotation: 0.8, color: css("--bg") } : undefined,
      },
    };
  });

  el.style.height = `${Math.max(180, lanes.length * 26 + 80)}px`;
  return mount(el, () => ({
    animation: false,
    grid: { left: compact() ? 108 : getLang() === "en" ? 190 : 150, right: compact() ? 8 : 24, top: 12, bottom: 40 },
    tooltip: {
      backgroundColor: t.surface,
      borderColor: t.line,
      borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 },
      formatter: (p) => {
        const b = p.value[3];
        const secs = Math.round((( ms(b.finished_at) ?? now) - ms(b.started_at)) / 1000);
        const lines = [
          `<b>${dsWithCode(b.dataset)}</b><br>${b.status}${b.stalled ? tr("<br>静默", "<br>Silent") : ""}`,
          `${secs}s${b.finished_at ? "" : tr("（进行中）", " (running)")}`,
          tr(`写入 ${(b.rows_written ?? 0).toLocaleString()} 行`, `${(b.rows_written ?? 0).toLocaleString()} rows written`),
        ];
        if (b.retry_count) lines.push(tr(`重试 ${b.retry_count} 次`, `${b.retry_count} retries`));
        if (b.window_start) lines.push(tr(`窗口 ${b.window_start} → ${b.window_end}`, `Window ${b.window_start} → ${b.window_end}`));
        if (b.error_message) lines.push(`<span style="opacity:.8">${b.error_message.slice(0, 120)}</span>`);
        return lines.join("<br>");
      },
    },
    xAxis: {
      type: "time",
      axisLine: { lineStyle: { color: t.line } },
      axisLabel: { color: t.muted, fontSize: 12 },
      splitLine: { lineStyle: { color: t.line } },
    },
    yAxis: {
      type: "category",
      data: lanes.map(ds),
      axisLine: { show: false },
      axisTick: { show: false },
      axisLabel: compact()
        ? { color: t.muted, fontSize: 12, width: 96, overflow: "truncate" }
        : { color: t.muted, fontSize: 12 },
    },
    series: [
      {
        type: "custom",
        renderItem: (params, api) => {
          const lane = api.value(0);
          const start = api.coord([api.value(1), lane]);
          const end = api.coord([api.value(2), lane]);
          const height = Math.min(api.size([0, 1])[1] * 0.55, 18);
          const rect = echarts.graphic.clipRectByRect(
            { x: start[0], y: start[1] - height / 2, width: Math.max(end[0] - start[0], 2), height },
            {
              x: params.coordSys.x,
              y: params.coordSys.y,
              width: params.coordSys.width,
              height: params.coordSys.height,
            },
          );
          return rect && { type: "rect", shape: { ...rect, r: 2 }, style: api.style() };
        },
        encode: { x: [1, 2], y: 0 },
        data,
      },
    ],
  }));
}

// --- quality timeline --------------------------------------------------------

// Status colours are reserved: they mean severity here and are never reused as
// "series 4". Each ships with its name in the legend, so severity is never
// carried by colour alone.
const SEVERITY = [
  ["error", "--cell-gap"],
  ["warning", "--stale"],
  ["info", "--empty"],
];

/** Findings per audited trade date, stacked by severity. */
export function severityTimeline(el, runs) {
  const t = tokens();
  if (!runs.length) {
    el.innerHTML = `<p class="muted">${tr("尚无审计记录。", "No audit output yet.")}</p>`;
    return null;
  }
  // Oldest first: a timeline that reads right-to-left is a timeline nobody reads.
  // Several audits can share a trade date; one bar per day keeps the labels readable.
  const byDay = new Map();
  for (const run of [...runs].reverse()) {
    const day = run.trade_date || run.run_id.slice(0, 8);
    const row = byDay.get(day) || { trade_date: day, by_severity: { error: 0, warning: 0, info: 0 } };
    for (const name of ["error", "warning", "info"]) row.by_severity[name] += run.by_severity?.[name] || 0;
    byDay.set(day, row);
  }
  const ordered = [...byDay.values()].sort((a, b) => String(a.trade_date).localeCompare(String(b.trade_date)));
  const labels = ordered.map((r) => r.trade_date);

  el.style.height = "220px";
  return mount(el, () => ({
    animation: false,
    grid: { left: 52, right: 16, top: 12, bottom: 48 },
    tooltip: { trigger: "axis", axisPointer: { type: "shadow" },
      backgroundColor: t.surface, borderColor: t.line, borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 } },
    legend: { data: SEVERITY.map(([name]) => statusText(name)), bottom: 0, icon: "rect",
      itemWidth: 12, itemHeight: 12, textStyle: { color: t.muted, fontSize: 12 } },
    xAxis: { type: "category", data: labels,
      axisLine: { lineStyle: { color: t.line } }, axisTick: { show: false },
      axisLabel: { color: t.muted, fontSize: 12, hideOverlap: true } },
    yAxis: { type: "value", splitLine: { lineStyle: { color: t.line } },
      axisLabel: { color: t.muted, fontSize: 12 } },
    series: SEVERITY.map(([name, token]) => ({
      name: statusText(name),
      type: "bar",
      stack: "sev",
      color: css(token),
      itemStyle: { borderColor: t.surface, borderWidth: 0.5 },
      barMaxWidth: 44,
      data: ordered.map((r) => r.by_severity[name] || 0),
    })),
  }));
}

// --- realtime minute line ----------------------------------------------------

/** One session's minute line: price and running average over the 240 bars, volume below. */
export function intradayLine(el, rows, { prevClose } = {}) {
  const t = tokens();
  if (!rows.length) {
    el.innerHTML = `<p class="muted">${tr("没有分时数据", "No minute line")}</p>`;
    return null;
  }
  const minutes = rows.map((r) => String(r.minute).slice(11, 16));
  const last = rows[rows.length - 1]?.price;
  const priceColor = prevClose == null || last == null ? t.series[0] : last >= prevClose ? t.up : t.down;
  el.style.height = compact() ? "220px" : "280px";
  return mount(el, () => ({
    animation: false,
    tooltip: {
      trigger: "axis",
      backgroundColor: t.surface,
      borderColor: t.line,
      borderWidth: 0.5,
      textStyle: { color: t.ink, fontSize: 12 },
    },
    legend: { data: [tr("价格", "Price"), tr("均价", "Average")], top: 0, textStyle: { color: t.muted, fontSize: 12 } },
    grid: [
      { left: compact() ? 48 : 62, right: 16, top: 28, height: "55%" },
      { left: compact() ? 48 : 62, right: 16, top: "75%", bottom: 24 },
    ],
    xAxis: [0, 1].map((i) => ({
      type: "category",
      gridIndex: i,
      data: minutes,
      axisLine: { lineStyle: { color: t.line } },
      axisTick: { show: false },
      axisLabel: { show: i === 1, color: t.muted, fontSize: 12, hideOverlap: true },
    })),
    yAxis: [0, 1].map((i) => ({
      type: "value",
      gridIndex: i,
      scale: true,
      splitNumber: i === 1 ? 2 : 5,
      splitLine: { lineStyle: { color: t.line } },
      axisLabel: { color: t.muted, fontSize: 12, formatter: i === 1 ? big : undefined },
    })),
    series: [
      {
        name: tr("价格", "Price"),
        type: "line",
        showSymbol: false,
        color: priceColor,
        data: rows.map((r) => r.price),
        markLine:
          prevClose == null
            ? undefined
            : {
                silent: true,
                symbol: "none",
                label: { formatter: tr("昨收", "Prev"), color: t.muted, fontSize: 12 },
                lineStyle: { color: t.muted, type: "dashed", width: 1 },
                data: [{ yAxis: prevClose }],
              },
      },
      { name: tr("均价", "Average"), type: "line", showSymbol: false, color: t.series[1], data: rows.map((r) => r.avg_price) },
      { name: tr("成交量", "Volume"), type: "bar", xAxisIndex: 1, yAxisIndex: 1, color: t.other, data: rows.map((r) => r.volume) },
    ],
  }));
}
