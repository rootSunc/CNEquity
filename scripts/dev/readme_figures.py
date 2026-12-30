"""Draw the README figures as SVG, one dark and one light file each.

    python scripts/dev/readme_figures.py

Writes docs/assets/readme-<figure>.<theme>.<lang>.svg (hero, pit, mcp-chat) in
Chinese and English. The README shows them with <picture>, so GitHub follows the
reader's theme; sync_docs.py keeps only the light file for PyPI. The MCP
exchange and the CATL closes are real, read from the lake behind the example.
"""

from __future__ import annotations

from datetime import date
from html import escape
from pathlib import Path

from cnequity.domain.datasets import DATASETS

OUT = Path(__file__).resolve().parents[2] / "docs" / "assets"

SANS = (
    '-apple-system, BlinkMacSystemFont, "PingFang SC", "Hiragino Sans GB", '
    '"Microsoft YaHei", "Segoe UI", Inter, sans-serif'
)
MONO = 'ui-monospace, "SF Mono", Menlo, Consolas, monospace'

THEMES = {
    "dark": dict(
        bg="#0d1117",
        bg2="#111827",
        panel="#161b22",
        chip="#1f2630",
        border="#2a3441",
        text="#e6edf3",
        muted="#8b949e",
        faint="#3a4553",
        green="#3fb950",
        green_soft="#1f6f3a",
        blue="#58a6ff",
        blue_soft="#1c3b63",
        amber="#d29922",
        amber_soft="#4a3810",
        purple="#a371f7",
        purple_soft="#33255a",
        red="#f85149",
        red_soft="#5a1f22",
        empty="#222b36",
        glow="0.35",
    ),
    "light": dict(
        bg="#ffffff",
        bg2="#f6f8fa",
        panel="#ffffff",
        chip="#f3f5f8",
        border="#d0d7de",
        text="#1f2328",
        muted="#59636e",
        faint="#c8d1da",
        green="#1a7f37",
        green_soft="#aceebb",
        blue="#0969da",
        blue_soft="#cfe3ff",
        amber="#9a6700",
        amber_soft="#fff1c5",
        purple="#8250df",
        purple_soft="#ece2ff",
        red="#cf222e",
        red_soft="#ffd8d3",
        empty="#eaeef2",
        glow="0.18",
    ),
}


def style(t: dict, extra: str = "") -> str:
    return f"""<style>
    .sans {{ font-family: {SANS}; }}
    .mono {{ font-family: {MONO}; }}
    .t {{ fill: {t["text"]}; }}
    .m {{ fill: {t["muted"]}; }}
    .card {{ fill: {t["panel"]}; stroke: {t["border"]}; stroke-width: 1; }}
    .chip {{ fill: {t["chip"]}; stroke: {t["border"]}; stroke-width: 1; }}
    {extra}
    @media (prefers-reduced-motion: reduce) {{
      * {{ animation: none !important; }}
    }}
  </style>"""


def head(w: int, h: int, label: str, title: str, desc: str) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" '
        f'height="{h}" role="img" aria-label="{escape(label)}">\n'
        f"  <title>{escape(title)}</title>\n  <desc>{escape(desc)}</desc>\n"
    )


def background(t: dict, w: int, h: int) -> str:
    return f"""  <defs>
    <linearGradient id="bg" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0" stop-color="{t["bg2"]}"/><stop offset="1" stop-color="{t["bg"]}"/>
    </linearGradient>
  </defs>
  <rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="18" fill="url(#bg)" stroke="{t["border"]}"/>
"""


# --------------------------------------------------------------------------- text

TEXT = {
    "zh": {
        "hero_label": "CNEquity：开源 A股本地数据湖，cne sync 每天把沪深京行情、财报、公告、资金面、期货期权数据增量写入本地 Parquet，用 Python、SQL、MCP 查询",
        "hero_title": "CNEquity 概览",
        "hero_desc": f"免注册、免 Token 的公开数据源经 cne sync 只补缺口、校验后原子发布到本地数据湖（{len(DATASETS)} 个数据集，按 L0–L9 分层的 Parquet），"
        "再通过 Python load()、SQL、AI MCP 和浏览器控制台 cne serve 查询。",
        "sources": "公开数据源",
        "sources_sub": "免注册 · 免 Token",
        "source_list": [
            "沪深京日线 · 复权因子",
            "财报 · 公告 · 公司事件",
            "资金面 · 龙虎榜 · 北向",
            "指数 · 行业 · 宏观",
            "期货 · 期权 · Greeks",
        ],
        "term_head": "每天一次 · 可定时",
        "term_key_w": 58,
        "terminal": [
            ("$", "cne sync"),
            ("规划", "只补缺口：37 个分区"),
            ("抓取", "daily_bars  adj_factors …"),
            ("校验", "主键 · 类型 · 质量门禁  ✓"),
            ("发布", "新修订 #1532 · 原子提交  ✓"),
        ],
        "badges": ("断了能接着跑", "写一半不留坏数据"),
        "lake": "本地数据湖",
        "lake_sub": f"{len(DATASETS)} 个数据集 · Parquet · 可复现",
        "today": "今天 ▲",
        "lake_foot": "每天续上一格，缺哪补哪",
        "query": "直接查询",
        "outputs": ["Python · load()", "SQL · DuckDB", "AI 助手 · MCP", "浏览器控制台 · cne serve"],
        "pit_label": "A股回测避免未来函数与幸存者偏差：CNEquity 财报按披露日 PIT 对齐，历史股票池保留退市股",
        "pit_title": "回测不踩坑：只用调仓日当时看得见的数据",
        "pit_desc": "示意图。同一个调仓日 2024-03-15，按披露日（PIT）取到 2023 三季报，按报告期对齐会误用 3 月 28 日才披露的 2023 年报；"
        "历史股票池保留之后退市的股票，今天的名单会漏掉它。",
        "pit_sub": "同一个调仓日，两种取法拿到的财报和股票池不一样。示意图，日期为示例。",
        "month_year": "{y} 年 {m} 月",
        "month": "{m} 月",
        "months_shown": (10, 12, 1, 3, 4, 5, 6),
        "pit_result_head": "调仓日拿到",
        "rows": [
            ("按披露日对齐", "CNEquity · PIT"),
            ("按报告期对齐", "常见写法"),
            ("历史股票池", "CNEquity · profile"),
            ("今天的名单", "只剩存活下来的股票"),
        ],
        "band_pit": ("中报", "2023 三季报", "年报", "2024 一季报"),
        "band_period": ("2023 三季报", "2023 年报", "2024 一季报"),
        "results": [
            ("2023 三季报", "调仓日之前已经披露"),
            ("2023 年报", "3 月 28 日才披露 · 未来函数"),
            ("包含 *ST 示例股", "当时它还在交易"),
            ("漏掉 *ST 示例股", "幸存者偏差 · 收益被高估"),
        ],
        "lookahead": "提前 13 天用上了年报",
        "delist_band": "*ST 示例股 · 仍在交易",
        "delisted": "✕ 退市",
        "gone": "已退市，不在今天的名单里",
        "rebal": "调仓日 03-15",
        "rebal_w": 88,
        "pit_foot": "CNEquity 的财报按披露时点严格 PIT；load() 用版本化股票池按研究日期筛选，保留之后退市的股票。",
        "chat_label": "在 Claude、ChatGPT、Cursor 等 AI 助手里通过 cne mcp 只读查询本地 A股数据湖：宁德时代最近 30 个交易日的最高收盘价",
        "chat_title": "AI 直接查 A股：cne mcp",
        "chat_desc": "真实 MCP 工具调用：resolve_symbol 把宁德时代解析为 300750.SZ，两次 run_sql 查询本地 daily_bars；"
        "回答最高收盘价出现在 2026-09-07，为 348.20 元（未复权）。右下为这 30 个交易日的收盘价走势。",
        "assistant": "AI 助手",
        "question": ["宁德时代最近 30 个交易日的最高收盘价是哪天？"],
        "tools_used": "调用 cnequity 的 3 个工具 ✓",
        "tools_w": 198,
        "resolved": "300750.SZ · 宁德时代 · stock",
        "rows_result": "30 行 · 2026-09-07 … 2026-10-26",
        "answer": [
            ("宁德时代（300750.SZ）最近 30 个交易日", ""),
            ("（2026-09-07 至 10-26）里，", ""),
            ("最高收盘价出现在 2026-09-07，", "hi"),
            ("为 348.20 元（未复权）。", "hi"),
            ("其次是 09-10 的 338.06 元", ""),
            ("和 09-14 的 337.11 元。", ""),
        ],
        "follow_up": "接着问：它的市盈率呢？",
        "ask": "提问",
        "result": "结果",
        "read_only": "只读",
        "lake_note": "默认只读你自己的本地数据湖",
        "spark": "300750.SZ 收盘价 · 这 30 个交易日 · 未复权",
        "peak": "348.20 · 09-07 最高",
    },
    "en": {
        "hero_label": "CNEquity: open-source China A-share data lake; cne sync appends Shanghai, Shenzhen and Beijing prices, financial statements, "
        "announcements, fund flows, futures and options to local Parquet every day, queried from Python, SQL and MCP",
        "hero_title": "CNEquity overview",
        "hero_desc": "Free public sources, no sign-up or token, flow through cne sync, which fetches only the gaps, validates and publishes "
        f"atomically into a local data lake ({len(DATASETS)} datasets, Parquet in layers L0–L9), queried with Python load(), SQL, AI over MCP "
        "and the cne serve dashboard.",
        "sources": "Public sources",
        "sources_sub": "No sign-up · no token",
        "source_list": [
            "Daily bars · adj. factors",
            "Financials · filings · events",
            "Flows · margin · Connect",
            "Indices · sectors · macro",
            "Futures · options · Greeks",
        ],
        "term_head": "Daily · schedulable",
        "term_key_w": 82,
        "terminal": [
            ("$", "cne sync"),
            ("plan", "gaps only: 37 partitions"),
            ("fetch", "daily_bars  adj_factors …"),
            ("check", "keys · types · quality  ✓"),
            ("publish", "revision #1532 · atomic  ✓"),
        ],
        "badges": ("Resumes after breaks", "No half-written data"),
        "lake": "Local data lake",
        "lake_sub": f"{len(DATASETS)} datasets · Parquet · versioned",
        "today": "today ▲",
        "lake_foot": "One more column a day, gaps refilled",
        "query": "Query with",
        "outputs": [
            "Python · load()",
            "SQL · DuckDB",
            "AI assistant · MCP",
            "Dashboard · cne serve",
        ],
        "pit_label": "Avoid look-ahead and survivorship bias in A-share backtests: CNEquity aligns financial statements to disclosure "
        "dates (point-in-time) and keeps delisted stocks in historical universes",
        "pit_title": "Backtest safely: use only what was known on the rebalance date",
        "pit_desc": "Illustration. On rebalance date 2024-03-15, aligning by disclosure date (PIT) returns the 2023 Q3 report, while "
        "aligning by period end wrongly uses the 2023 annual report published on 28 March; the historical universe keeps a "
        "stock that later delisted, which today's list misses.",
        "pit_sub": "Same rebalance date, two ways to fetch, different statements and universe. Illustration; dates are examples.",
        "month_year": "{mon} {y}",
        "month": "{mon}",
        "months_shown": (10, 12, 1, 3, 4, 5, 6),
        "pit_result_head": "On rebalance day",
        "rows": [
            ("By disclosure date", "CNEquity · PIT"),
            ("By period end", "common shortcut"),
            ("Historical universe", "CNEquity · profile"),
            ("Today's list", "survivors only"),
        ],
        "band_pit": ("H1", "2023 Q3 report", "FY", "2024 Q1"),
        "band_period": ("2023 Q3 report", "2023 annual", "2024 Q1"),
        "results": [
            ("2023 Q3 report", "already disclosed"),
            ("2023 annual report", "not out until 28 Mar"),
            ("includes *ST Example", "still trading then"),
            ("misses *ST Example", "survivorship bias"),
        ],
        "lookahead": "used 13 days early",
        "delist_band": "*ST Example · still trading",
        "delisted": "✕ delisted",
        "gone": "delisted, not on today's list",
        "rebal": "Rebalance 03-15",
        "rebal_w": 108,
        "pit_foot": "Statements align to disclosure dates (strict PIT); load() filters a versioned universe as of each date, keeping later delistings.",
        "chat_label": "Querying a local A-share data lake read-only from Claude, ChatGPT, Cursor and other AI assistants through cne mcp: "
        "CATL's highest close in the last 30 trading days",
        "chat_title": "Ask AI about A shares: cne mcp",
        "chat_desc": "Real MCP tool calls: resolve_symbol maps 宁德时代 (CATL) to 300750.SZ and two run_sql calls read the local daily_bars; "
        "the answer is a highest close of CNY 348.20 on 2026-09-07 (unadjusted). Bottom right: closes over those 30 trading days.",
        "assistant": "AI assistant",
        "question": ["Which day had CATL's highest close", "in the last 30 trading days?"],
        "tools_used": "Used 3 cnequity tools ✓",
        "tools_w": 176,
        "resolved": "300750.SZ · 宁德时代 (CATL) · stock",
        "rows_result": "30 rows · 2026-09-07 … 2026-10-26",
        "answer": [
            ("Over CATL's (300750.SZ) last 30 trading", ""),
            ("days (2026-09-07 to 2026-10-26),", ""),
            ("the highest close was on 2026-09-07", "hi"),
            ("at CNY 348.20 (unadjusted).", "hi"),
            ("Next were 09-10 at 338.06", ""),
            ("and 09-14 at 337.11.", ""),
        ],
        "follow_up": "Follow up: what about its P/E?",
        "ask": "ask",
        "result": "result",
        "read_only": "read-only",
        "lake_note": "reads your own local lake by default",
        "spark": "300750.SZ close · those 30 trading days · unadjusted",
        "peak": "348.20 · 09-07 high",
    },
}
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


# --------------------------------------------------------------------------- hero

LAYERS = ["L0", "L1", "L2", "L3", "L4", "L5", "L6", "L7", "L8", "L9"]
# how many trailing columns each layer has history for (of 15)
HISTORY = [15, 15, 15, 15, 13, 15, 15, 9, 12, 7]
CYCLE = 8  # seconds


def hero(t: dict, L: dict) -> str:
    w, h = 900, 360
    css = f"""
    .flow {{ stroke: {t["blue"]}; stroke-width: 1.6; stroke-dasharray: 5 6; fill: none;
             animation: flow 0.9s linear infinite; }}
    .flow2 {{ stroke: {t["green"]}; }}
    @keyframes flow {{ to {{ stroke-dashoffset: -11; }} }}
    .pkt {{ animation: pkt 2.4s linear infinite; }}
    @keyframes pkt {{ 0% {{ transform: translateX(0); opacity: 0; }} 15% {{ opacity: 1; }}
                     85% {{ opacity: 1; }} 100% {{ transform: translateX(38px); opacity: 0; }} }}
    .ln {{ animation: ln {CYCLE}s infinite; }}
    @keyframes ln {{ 0%, 72% {{ opacity: 1; }} 76%, 99% {{ opacity: 0; }} 100% {{ opacity: 1; }} }}
    .today {{ fill: {t["green"]}; animation: today {CYCLE}s infinite; }}
    @keyframes today {{ 0%, 72% {{ fill: {t["green"]}; }} 76%, 99% {{ fill: {t["empty"]}; }}
                       100% {{ fill: {t["green"]}; }} }}
    .cur {{ animation: blink 1s steps(1) infinite; }}
    @keyframes blink {{ 50% {{ opacity: 0; }} }}
    @media (prefers-reduced-motion: reduce) {{
    }}"""
    s = [
        head(
            w,
            h,
            L["hero_label"],
            L["hero_title"],
            L["hero_desc"],
        ),
        "  <defs>\n  " + style(t, css) + "\n  </defs>\n",
        background(t, w, h),
    ]

    # column 1: sources
    x, y, cw, ch = 24, 40, 236, 244
    s.append(f'  <rect class="card" x="{x}" y="{y}" width="{cw}" height="{ch}" rx="14"/>\n')
    s.append(
        f'  <text class="sans t" x="{x + 18}" y="{y + 30}" font-size="16" font-weight="650">{L["sources"]}</text>\n'
    )
    s.append(
        f'  <text class="sans" x="{x + 18}" y="{y + 50}" font-size="12" fill="{t["green"]}">{L["sources_sub"]}</text>\n'
    )
    for i, label in enumerate(L["source_list"]):
        cy = y + 66 + i * 34
        s.append(
            f'  <rect class="chip" x="{x + 14}" y="{cy}" width="{cw - 28}" height="26" rx="7"/>\n'
        )
        s.append(f'  <circle cx="{x + 28}" cy="{cy + 13}" r="3" fill="{t["blue"]}"/>\n')
        s.append(
            f'  <text class="sans t" x="{x + 40}" y="{cy + 17.5}" font-size="12.5">{label}</text>\n'
        )

    # column 2: terminal
    tx, ty, tw, th = 300, 40, 286, 178
    s.append(f'  <rect class="card" x="{tx}" y="{ty}" width="{tw}" height="{th}" rx="14"/>\n')
    for i, c in enumerate(("#ff5f57", "#febc2e", "#28c840")):
        s.append(f'  <circle cx="{tx + 20 + i * 16}" cy="{ty + 20}" r="5" fill="{c}"/>\n')
    s.append(
        f'  <text class="sans m" x="{tx + tw - 16}" y="{ty + 24}" font-size="12" text-anchor="end">{L["term_head"]}</text>\n'
    )
    s.append(
        f'  <line x1="{tx}" y1="{ty + 38}" x2="{tx + tw}" y2="{ty + 38}" stroke="{t["border"]}"/>\n'
    )
    for i, (k, v) in enumerate(L["terminal"]):
        ly = ty + 64 + i * 24
        fill = t["green"] if i >= 3 else t["text"]
        kfill = t["blue"] if i else t["green"]
        delay = i * 0.55
        s.append(
            f'  <g class="ln" style="animation-delay:{delay:.2f}s">'
            f'<text class="mono" x="{tx + 18}" y="{ly}" font-size="12.5" fill="{kfill}">{k}</text>'
            f'<text class="mono" x="{tx + (34 if i == 0 else L["term_key_w"])}" y="{ly}" font-size="12.5" fill="{fill}">{escape(v)}</text></g>\n'
        )
    s.append(
        f'  <rect class="cur" x="{tx + 108}" y="{ty + 54}" width="7" height="13" fill="{t["muted"]}"/>\n'
    )
    for i, label in enumerate(L["badges"]):
        bx = tx + i * 147
        s.append(
            f'  <rect class="chip" x="{bx}" y="{ty + th + 16}" width="139" height="32" rx="8"/>\n'
        )
        s.append(
            f'  <text class="sans t" x="{bx + 69.5}" y="{ty + th + 36.5}" font-size="12" text-anchor="middle">{label}</text>\n'
        )
    # column 3: lake
    lx, ly0, lw, lh = 626, 40, 250, 244
    s.append(f'  <rect class="card" x="{lx}" y="{ly0}" width="{lw}" height="{lh}" rx="14"/>\n')
    s.append(
        f'  <text class="sans t" x="{lx + 18}" y="{ly0 + 30}" font-size="16" font-weight="650">{L["lake"]}</text>\n'
    )
    s.append(
        f'  <text class="sans m" x="{lx + 18}" y="{ly0 + 50}" font-size="12">{L["lake_sub"]}</text>\n'
    )
    gx, gy, cell, gap, cols = lx + 46, ly0 + 66, 9, 3, 15
    for r, (layer, hist) in enumerate(zip(LAYERS, HISTORY, strict=True)):
        ry = gy + r * (cell + gap)
        s.append(
            f'  <text class="mono m" x="{lx + 18}" y="{ry + 8.5}" font-size="10">{layer}</text>\n'
        )
        for c in range(cols):
            cx = gx + c * (cell + gap)
            if c == cols - 1:
                s.append(
                    f'  <rect class="today" style="animation-delay:{2.2 + r * 0.05:.2f}s" x="{cx}" y="{ry}" '
                    f'width="{cell}" height="{cell}" rx="2"/>\n'
                )
            elif c >= cols - hist:
                op = 0.55 + 0.45 * ((r * 7 + c * 3) % 5) / 4
                s.append(
                    f'  <rect x="{cx}" y="{ry}" width="{cell}" height="{cell}" rx="2" fill="{t["green"]}" opacity="{op:.2f}"/>\n'
                )
            else:
                s.append(
                    f'  <rect x="{cx}" y="{ry}" width="{cell}" height="{cell}" rx="2" fill="{t["empty"]}"/>\n'
                )
    today_x = gx + (cols - 1) * (cell + gap) + cell / 2
    s.append(
        f'  <text class="sans" x="{today_x}" y="{gy + 10 * (cell + gap) + 14}" font-size="11" fill="{t["green"]}" text-anchor="end">{L["today"]}</text>\n'
    )
    s.append(
        f'  <text class="sans m" x="{lx + 18}" y="{ly0 + lh - 16}" font-size="12">{L["lake_foot"]}</text>\n'
    )

    # connectors + packets
    for x1, x2, cls, delay in ((260, 300, "flow", 0), (586, 626, "flow flow2", 1.2)):
        s.append(f'  <path class="{cls}" d="M{x1} 129 L{x2 - 4} 129"/>\n')
        s.append(
            f'  <path d="M{x2 - 6} 125 L{x2} 129 L{x2 - 6} 133" fill="none" stroke="{t["blue"] if cls == "flow" else t["green"]}" stroke-width="1.6"/>\n'
        )
        color = t["blue"] if cls == "flow" else t["green"]
        for k in range(2):
            s.append(
                f'  <circle class="pkt" style="animation-delay:{delay + k * 1.2:.1f}s" cx="{x1}" cy="129" r="3" fill="{color}"/>\n'
            )

    # outputs row
    oy = 312
    s.append(f'  <text class="sans m" x="24" y="{oy + 21}" font-size="12.5">{L["query"]}</text>\n')
    widths = [176, 150, 160, 246]
    ox = 104
    for label, wd in zip(L["outputs"], widths, strict=True):
        s.append(f'  <rect class="chip" x="{ox}" y="{oy}" width="{wd}" height="32" rx="8"/>\n')
        s.append(
            f'  <text class="mono t" x="{ox + wd / 2}" y="{oy + 20.5}" font-size="12.5" text-anchor="middle">{escape(label)}</text>\n'
        )
        ox += wd + 10
    s.append("</svg>\n")
    return "".join(s)


# --------------------------------------------------------------------------- PIT

D0, D1 = date(2023, 10, 1), date(2024, 6, 30)
AX0, AX1 = 196, 652
REBAL = date(2024, 3, 15)


def dx(d: date) -> float:
    return AX0 + (d - D0).days / (D1 - D0).days * (AX1 - AX0)


def band(t: dict, y: float, segs, hit_tone: str) -> str:
    out = []
    for a, b, label in segs:
        x1, x2 = dx(a), dx(b)
        hit = a <= REBAL < b
        if hit:
            fill = t["green_soft"] if hit_tone == "ok" else t["red_soft"]
            stroke = t["green"] if hit_tone == "ok" else t["red"]
        else:
            fill, stroke = t["chip"], t["border"]
        out.append(
            f'  <rect x="{x1 + 1:.1f}" y="{y}" width="{x2 - x1 - 2:.1f}" height="28" rx="6" '
            f'fill="{fill}" stroke="{stroke}"/>\n'
        )
        weight = ' font-weight="650"' if hit else ""
        if x2 - x1 > 40:
            out.append(
                f'  <text class="sans t" x="{(x1 + x2) / 2:.1f}" y="{y + 18.5}" font-size="11.5" '
                f'text-anchor="middle"{weight}>{label}</text>\n'
            )
    return "".join(out)


def result(t: dict, y: float, ok: bool, line1: str, line2: str) -> str:
    color = t["green"] if ok else t["red"]
    soft = t["green_soft"] if ok else t["red_soft"]
    x = 680
    return (
        f'  <rect x="{x}" y="{y - 4}" width="196" height="36" rx="8" fill="{soft}" fill-opacity="0.35" stroke="{color}"/>\n'
        f'  <text class="sans" x="{x + 14}" y="{y + 12}" font-size="12.5" font-weight="650" fill="{color}">{"✓" if ok else "✗"}  {line1}</text>\n'
        f'  <text class="sans m" x="{x + 32}" y="{y + 27}" font-size="11">{line2}</text>\n'
    )


def label(t: dict, y: float, main: str, sub: str) -> str:
    return (
        f'  <text class="sans t" x="24" y="{y + 13}" font-size="13" font-weight="650">{main}</text>\n'
        f'  <text class="sans m" x="24" y="{y + 29}" font-size="11">{sub}</text>\n'
    )


def pit(t: dict, L: dict) -> str:
    w, h = 900, 404
    css = """
    .pulse { animation: pulse 2.4s ease-in-out infinite; transform-box: fill-box; transform-origin: center; }
    @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.35; } }"""
    s = [
        head(
            w,
            h,
            L["pit_label"],
            L["pit_title"],
            L["pit_desc"],
        ),
        "  <defs>\n  " + style(t, css) + "\n  </defs>\n",
        background(t, w, h),
    ]
    s.append(
        f'  <text class="sans t" x="24" y="40" font-size="18" font-weight="700">{L["pit_title"]}</text>\n'
    )
    s.append(f'  <text class="sans m" x="24" y="62" font-size="12.5">{L["pit_sub"]}</text>\n')

    # month axis
    s.append(f'  <line x1="{AX0}" y1="98" x2="{AX1}" y2="98" stroke="{t["border"]}"/>\n')
    for m in range(9):
        yy, mm = (2023, 10 + m) if m < 3 else (2024, m - 2)
        x = dx(date(yy, mm, 1))
        s.append(f'  <line x1="{x:.1f}" y1="94" x2="{x:.1f}" y2="98" stroke="{t["faint"]}"/>\n')
        names = {"y": yy, "m": mm, "mon": MONTHS[mm - 1]}
        if mm in (10, 1):
            s.append(
                f'  <text class="sans t" x="{x + 3:.1f}" y="90" font-size="10.5" font-weight="650">{L["month_year"].format(**names)}</text>\n'
            )
        elif mm in L["months_shown"]:
            s.append(
                f'  <text class="sans m" x="{x + 3:.1f}" y="90" font-size="10.5">{L["month"].format(**names)}</text>\n'
            )
    # result column header
    s.append(
        f'  <text class="sans m" x="680" y="89" font-size="11.5">{L["pit_result_head"]}</text>\n'
    )

    # rows
    r1, r2, r3, r4 = 112, 160, 236, 284
    s.append(label(t, r1, *L["rows"][0]))
    s.append(
        band(
            t,
            r1,
            [
                (D0, date(2023, 10, 27), L["band_pit"][0]),
                (date(2023, 10, 27), date(2024, 3, 28), L["band_pit"][1]),
                (date(2024, 3, 28), date(2024, 4, 26), L["band_pit"][2]),
                (date(2024, 4, 26), D1, L["band_pit"][3]),
            ],
            "ok",
        )
    )
    s.append(result(t, r1, True, *L["results"][0]))

    s.append(label(t, r2, *L["rows"][1]))
    s.append(
        band(
            t,
            r2,
            [
                (D0, date(2023, 12, 31), L["band_period"][0]),
                (date(2023, 12, 31), date(2024, 3, 31), L["band_period"][1]),
                (date(2024, 3, 31), D1, L["band_period"][2]),
            ],
            "bad",
        )
    )
    # look-ahead bracket
    a, b = dx(REBAL), dx(date(2024, 3, 28))
    yb = r2 + 36
    s.append(
        f'  <path d="M{a:.1f} {yb} L{a:.1f} {yb + 5} L{b:.1f} {yb + 5} L{b:.1f} {yb}" fill="none" stroke="{t["red"]}" stroke-width="1.4"/>\n'
    )
    s.append(
        f'  <text class="sans" x="{b + 6:.1f}" y="{yb + 9}" font-size="11" fill="{t["red"]}">{L["lookahead"]}</text>\n'
    )
    s.append(result(t, r2, False, *L["results"][1]))

    s.append(
        f'  <line x1="24" y1="{r3 - 16}" x2="876" y2="{r3 - 16}" stroke="{t["border"]}" stroke-dasharray="3 4"/>\n'
    )

    s.append(label(t, r3, *L["rows"][2]))
    delist = date(2024, 5, 20)
    x1, x2 = dx(D0), dx(delist)
    s.append(
        f'  <rect x="{x1 + 1:.1f}" y="{r3}" width="{x2 - x1 - 2:.1f}" height="28" rx="6" fill="{t["green_soft"]}" stroke="{t["green"]}"/>\n'
    )
    s.append(
        f'  <text class="sans t" x="{(x1 + x2) / 2:.1f}" y="{r3 + 18.5}" font-size="11.5" text-anchor="middle">{L["delist_band"]}</text>\n'
    )
    s.append(
        f'  <text class="sans" x="{x2 + 8:.1f}" y="{r3 + 18.5}" font-size="12" font-weight="650" fill="{t["red"]}">{L["delisted"]}</text>\n'
    )
    s.append(result(t, r3, True, *L["results"][2]))

    s.append(label(t, r4, *L["rows"][3]))
    s.append(
        f'  <rect x="{AX0 + 1}" y="{r4}" width="{AX1 - AX0 - 2}" height="28" rx="6" fill="none" stroke="{t["faint"]}" stroke-dasharray="4 4"/>\n'
    )
    s.append(
        f'  <text class="sans m" x="{(AX0 + dx(REBAL)) / 2:.1f}" y="{r4 + 18.5}" font-size="11.5" text-anchor="middle">{L["gone"]}</text>\n'
    )
    s.append(result(t, r4, False, *L["results"][3]))

    # rebalance line on top
    x = dx(REBAL)
    s.append(
        f'  <line x1="{x:.1f}" y1="100" x2="{x:.1f}" y2="{r4 + 40}" stroke="{t["blue"]}" stroke-width="2"/>\n'
    )
    s.append(
        f'  <rect x="{x - L["rebal_w"] / 2:.1f}" y="{r4 + 42}" width="{L["rebal_w"]}" height="22" rx="11" fill="{t["blue"]}"/>\n'
    )
    s.append(
        f'  <text class="sans" x="{x:.1f}" y="{r4 + 57}" font-size="11.5" font-weight="650" fill="{t["bg"]}" text-anchor="middle">{L["rebal"]}</text>\n'
    )
    for ry in (r1, r2, r3, r4):
        s.append(
            f'  <circle class="pulse" cx="{x:.1f}" cy="{ry + 14}" r="4" fill="{t["blue"]}" stroke="{t["panel"]}" stroke-width="2"/>\n'
        )

    s.append(
        f'  <text class="sans m" x="24" y="{h - 18}" font-size="11.5">{L["pit_foot"]}</text>\n'
    )
    s.append("</svg>\n")
    return "".join(s)


# --------------------------------------------------------------------------- MCP chat

# real exchange from docs/assets/mcp-chat-demo.zh.svg; closes read from the lake


def chat_steps(L: dict) -> list[tuple[str, list[str], str]]:
    return [
        ("resolve_symbol", ['query: "宁德时代"'], L["resolved"]),
        (
            "run_sql",
            [
                "SELECT trade_date, close FROM daily_bars",
                "WHERE symbol = '300750.SZ'",
                "ORDER BY close DESC LIMIT 3",
            ],
            "09-07 348.20 · 09-10 338.06 · 09-14 337.11",
        ),
        (
            "run_sql",
            [
                "SELECT count(*), min(trade_date), max(trade_date)",
                "FROM daily_bars WHERE symbol = '300750.SZ'",
            ],
            L["rows_result"],
        ),
    ]


CLOSES = [
    348.2,
    335.49,
    336.84,
    338.06,
    330.51,
    337.11,
    316.36,
    305.48,
    304.3,
    301.95,
    297.1,
    304.63,
    301.0,
    293.5,
    291.99,
    286.8,
    291.11,
    286.75,
    297.75,
    298.38,
    289.1,
    280.12,
    278.5,
    277.0,
    267.02,
    259.08,
    227.9,
    220.41,
    237.6,
    238.0,
]


def mcp_chat(t: dict, L: dict) -> str:
    w, h = 900, 452
    cyc = 6
    css = f"""
    .flow {{ stroke-width: 1.6; stroke-dasharray: 5 6; fill: none; animation: flow 0.9s linear infinite; }}
    .back {{ animation-direction: reverse; }}
    @keyframes flow {{ to {{ stroke-dashoffset: -11; }} }}
    .step {{ animation: step {cyc}s infinite; transform-box: fill-box; transform-origin: center; }}
    @keyframes step {{ 0%, 100% {{ transform: scale(1); }} 6% {{ transform: scale(1.25); }} 14% {{ transform: scale(1); }} }}
    .peak {{ animation: peak 2s ease-in-out infinite; transform-box: fill-box; transform-origin: center; }}
    @keyframes peak {{ 0%, 100% {{ opacity: 0.25; transform: scale(1); }} 50% {{ opacity: 0.6; transform: scale(1.6); }} }}"""
    s = [
        head(
            w,
            h,
            L["chat_label"],
            L["chat_title"],
            L["chat_desc"],
        ),
        "  <defs>\n  "
        + style(t, css)
        + f"""
    <linearGradient id="area" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0" stop-color="{t["green"]}" stop-opacity="0.35"/><stop offset="1" stop-color="{t["green"]}" stop-opacity="0"/>
    </linearGradient>
  </defs>
""",
        background(t, w, h),
    ]

    # ---- left: chat window
    lx, ly, lw, lh = 24, 24, 360, 404
    s.append(f'  <rect class="card" x="{lx}" y="{ly}" width="{lw}" height="{lh}" rx="14"/>\n')
    for i, c in enumerate(("#ff5f57", "#febc2e", "#28c840")):
        s.append(f'  <circle cx="{lx + 20 + i * 16}" cy="{ly + 20}" r="5" fill="{c}"/>\n')
    s.append(
        f'  <text class="sans m" x="{lx + lw - 16}" y="{ly + 24}" font-size="12" text-anchor="end">{L["assistant"]}</text>\n'
    )
    s.append(
        f'  <line x1="{lx}" y1="{ly + 38}" x2="{lx + lw}" y2="{ly + 38}" stroke="{t["border"]}"/>\n'
    )
    bw = 312
    bx = lx + lw - 16 - bw
    qn = len(L["question"])
    s.append(
        f'  <rect x="{bx}" y="{ly + 54}" width="{bw}" height="{18 + 18 * qn}" rx="12" fill="{t["blue"]}"/>\n'
    )
    for k, q in enumerate(L["question"]):
        s.append(
            f'  <text class="sans" x="{bx + bw / 2}" y="{ly + 77 + k * 18}" font-size="13" fill="{t["bg"]}" font-weight="600" text-anchor="middle">{escape(q)}</text>\n'
        )
    cy = ly + 108 + (qn - 1) * 18
    s.append(
        f'  <rect class="chip" x="{lx + 16}" y="{cy}" width="{L["tools_w"]}" height="26" rx="13"/>\n'
    )
    s.append(f'  <circle cx="{lx + 31}" cy="{cy + 13}" r="4" fill="{t["green"]}"/>\n')
    s.append(
        f'  <text class="sans m" x="{lx + 42}" y="{cy + 17.5}" font-size="11.5">{L["tools_used"]}</text>\n'
    )
    ay = cy + 56
    for k, (line, tone) in enumerate(L["answer"]):
        if tone == "hi":
            s.append(
                f'  <rect x="{lx + 12}" y="{ay + k * 25 - 17}" width="{lw - 24}" height="24" fill="{t["green_soft"]}" fill-opacity="0.45" rx="{6 if k in (2, 3) else 0}"/>\n'
            )
        fill = t["green"] if tone == "hi" else t["text"]
        weight = ' font-weight="700"' if tone == "hi" else ""
        s.append(
            f'  <text class="sans" x="{lx + 18}" y="{ay + k * 25}" font-size="13.5" fill="{fill}"{weight}>{escape(line)}</text>\n'
        )
    iy = ly + lh - 52
    s.append(
        f'  <rect class="chip" x="{lx + 16}" y="{iy}" width="{lw - 32}" height="36" rx="10"/>\n'
    )
    s.append(
        f'  <text class="sans m" x="{lx + 30}" y="{iy + 23}" font-size="12.5">{escape(L["follow_up"])}</text>\n'
    )
    s.append(f'  <circle cx="{lx + lw - 36}" cy="{iy + 18}" r="11" fill="{t["blue"]}"/>\n')
    s.append(
        f'  <path d="M{lx + lw - 40} {iy + 18} L{lx + lw - 32} {iy + 18} M{lx + lw - 36} {iy + 14} L{lx + lw - 32} {iy + 18} L{lx + lw - 36} {iy + 22}" stroke="{t["bg"]}" stroke-width="1.8" fill="none" stroke-linecap="round"/>\n'
    )

    # ---- middle: MCP bridge
    mx = 442
    s.append(f'  <path class="flow" stroke="{t["blue"]}" d="M{lx + lw} 150 L{mx - 36} 150"/>\n')
    s.append(f'  <path class="flow" stroke="{t["blue"]}" d="M{mx + 36} 150 L{500 - 4} 150"/>\n')
    s.append(
        f'  <path d="M{500 - 9} 145 L{500 - 3} 150 L{500 - 9} 155" fill="none" stroke="{t["blue"]}" stroke-width="1.6"/>\n'
    )
    s.append(
        f'  <path class="flow back" stroke="{t["green"]}" d="M{lx + lw + 4} 300 L{mx - 36} 300"/>\n'
    )
    s.append(f'  <path class="flow back" stroke="{t["green"]}" d="M{mx + 36} 300 L500 300"/>\n')
    s.append(
        f'  <path d="M{lx + lw + 9} 295 L{lx + lw + 3} 300 L{lx + lw + 9} 305" fill="none" stroke="{t["green"]}" stroke-width="1.6"/>\n'
    )
    s.append(
        f'  <text class="sans" x="{mx}" y="138" font-size="11" fill="{t["blue"]}" text-anchor="middle">{L["ask"]}</text>\n'
    )
    s.append(
        f'  <text class="sans" x="{mx}" y="322" font-size="11" fill="{t["green"]}" text-anchor="middle">{L["result"]}</text>\n'
    )
    s.append(
        f'  <line x1="{mx}" y1="160" x2="{mx}" y2="290" stroke="{t["border"]}" stroke-dasharray="2 4"/>\n'
    )
    s.append(
        f'  <rect x="{mx - 36}" y="196" width="72" height="58" rx="12" fill="{t["purple_soft"]}" stroke="{t["purple"]}"/>\n'
    )
    s.append(
        f'  <text class="mono" x="{mx}" y="221" font-size="14" font-weight="700" fill="{t["purple"]}" text-anchor="middle">MCP</text>\n'
    )
    s.append(
        f'  <text class="sans m" x="{mx}" y="241" font-size="11" text-anchor="middle">{L["read_only"]}</text>\n'
    )

    # ---- right: lake + tool calls
    rx, ry, rw, rh = 500, 24, 376, 404
    s.append(f'  <rect class="card" x="{rx}" y="{ry}" width="{rw}" height="{rh}" rx="14"/>\n')
    s.append(
        f'  <text class="mono t" x="{rx + 18}" y="{ry + 28}" font-size="14" font-weight="700">cne mcp</text>\n'
    )
    s.append(
        f'  <text class="sans m" x="{rx + 90}" y="{ry + 28}" font-size="12">{L["lake_note"]}</text>\n'
    )
    s.append(
        f'  <line x1="{rx}" y1="{ry + 42}" x2="{rx + rw}" y2="{ry + 42}" stroke="{t["border"]}"/>\n'
    )
    y = ry + 62
    dots = []
    for name, args, res in chat_steps(L):
        height = 17 * (len(args) + 2) + 10
        dots.append(y)
        s.append(
            f'  <text class="mono" x="{rx + 44}" y="{y + 4}" font-size="12" font-weight="700" fill="{t["purple"]}">{name}</text>\n'
        )
        for k, a in enumerate(args):
            s.append(
                f'  <text class="mono" x="{rx + 44}" y="{y + 21 + k * 17}" font-size="10.5" fill="{t["blue"]}">{escape(a)}</text>\n'
            )
        s.append(
            f'  <text class="mono" x="{rx + 44}" y="{y + 21 + len(args) * 17}" font-size="10.5" fill="{t["green"]}">→ {escape(res)}</text>\n'
        )
        y += height
    s.append(
        f'  <line x1="{rx + 24}" y1="{dots[0]}" x2="{rx + 24}" y2="{dots[-1]}" stroke="{t["border"]}" stroke-width="1.5"/>\n'
    )
    for n, dy in enumerate(dots):
        s.append(
            f'  <circle class="step" style="animation-delay:{n * 0.6:.1f}s" cx="{rx + 24}" cy="{dy}" r="9" fill="{t["purple_soft"]}" stroke="{t["purple"]}"/>\n'
        )
        s.append(
            f'  <text class="mono" x="{rx + 24}" y="{dy + 3.5}" font-size="10" font-weight="700" fill="{t["purple"]}" text-anchor="middle">{n + 1}</text>\n'
        )

    # sparkline
    sx, sy, sw, sh = rx + 18, y + 22, rw - 36, ry + rh - (y + 22) - 22
    s.append(
        f'  <line x1="{rx}" y1="{y + 2}" x2="{rx + rw}" y2="{y + 2}" stroke="{t["border"]}"/>\n'
    )
    s.append(f'  <text class="sans m" x="{sx}" y="{y + 18}" font-size="11.5">{L["spark"]}</text>\n')
    lo, hi = min(CLOSES), max(CLOSES)
    top, bot = sy + 22, sy + sh

    def pt(i: int, v: float) -> tuple[float, float]:
        return sx + i / (len(CLOSES) - 1) * sw, bot - (v - lo) / (hi - lo) * (bot - top)

    pts = [pt(i, v) for i, v in enumerate(CLOSES)]
    line = " ".join(f"{x:.1f},{yy:.1f}" for x, yy in pts)
    s.append(f'  <polygon points="{sx},{bot} {line} {sx + sw},{bot}" fill="url(#area)"/>\n')
    s.append(
        f'  <polyline points="{line}" fill="none" stroke="{t["green"]}" stroke-width="1.8" stroke-linejoin="round"/>\n'
    )
    px, py = pts[0]
    s.append(f'  <circle class="peak" cx="{px}" cy="{py}" r="7" fill="{t["green"]}"/>\n')
    s.append(
        f'  <circle cx="{px}" cy="{py}" r="3.5" fill="{t["green"]}" stroke="{t["panel"]}" stroke-width="1.5"/>\n'
    )
    s.append(
        f'  <text class="mono" x="{px + 10}" y="{py - 8}" font-size="11" font-weight="700" fill="{t["green"]}">{L["peak"]}</text>\n'
    )
    s.append("</svg>\n")
    return "".join(s)


def main() -> None:
    figures = (
        ("hero", hero),
        ("pit", pit),
        ("mcp-chat", mcp_chat),
    )
    for name, fn in figures:
        for lang, L in TEXT.items():
            for theme, t in THEMES.items():
                path = OUT / f"readme-{name}.{theme}.{lang}.svg"
                path.write_text(fn(t, L), encoding="utf-8")
                print(path.relative_to(OUT.parents[1]))


if __name__ == "__main__":
    main()
