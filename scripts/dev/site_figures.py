"""Draw the documentation homepage figures as animated SVG, dark and light.

    python scripts/dev/site_figures.py

Writes docs/assets/site-<figure>.<theme>.<lang>.svg: narrow (560 wide),
frameless figures that sit beside text on the homepage. They reuse the README
figures' theme and helpers. Every figure is complete with animation off: a
static renderer shows the end state. The provenance rows are real lake values.
"""

from __future__ import annotations

import sys
from datetime import date
from html import escape
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import readme_figures as rf  # noqa: E402

W = 560
CYCLE = 10.0  # seconds per loop
PRE = ".mono { white-space: pre; }\n"  # keep code indentation


def appear(name: str, at: float, hide: float = 93.0) -> str:
    """Keyframes: hidden until `at` seconds, shown until the loop resets."""
    p = min(at / CYCLE * 100, hide - 2)
    return (
        f"@keyframes {name} {{ 0%, {p:.1f}% {{ opacity: 0; }} {p + 1.5:.1f}%, {hide}% "
        f"{{ opacity: 1; }} {hide + 3}%, 100% {{ opacity: 0; }} }}\n"
        f".{name} {{ animation: {name} {CYCLE}s infinite; }}\n"
    )


def open_svg(t: dict, h: int, label: str, css: str) -> list[str]:
    return [
        rf.head(W, h, label, label, label),
        "  <defs>\n  " + rf.style(t, css + PRE) + "\n  </defs>\n",
    ]


def text(x, y, s, size=12, cls="sans t", fill=None, anchor=None, weight=None) -> str:
    a = f' fill="{fill}"' if fill else ""
    a += f' text-anchor="{anchor}"' if anchor else ""
    a += f' font-weight="{weight}"' if weight else ""
    return f'<text class="{cls}" x="{x}" y="{y}" font-size="{size}"{a}>{escape(s)}</text>'


TEXT = {
    "zh": {
        "res_label": "断点续跑示意：cne sync 第一次运行时网络中断，再次运行只补没抓完的分区，已完成的分区不会重复下载，全部校验通过后原子发布",
        "run1": "$ cne sync",
        "run2": "$ cne sync   # 再跑一次",
        "cut": "✕ 网络中断",
        "skip": "跳过 33 个已完成分区",
        "publish": "✓ 校验通过 · 原子发布 #1533",
        "pit_label": "A股回测如何避免未来函数与幸存者偏差：调仓日按披露日取到已披露的三季报，按报告期会误用尚未披露的年报；历史股票池保留之后退市的股票",
        "pit_rows": [
            ("按披露日", "CNEquity"),
            ("按报告期", "常见写法"),
            ("历史股票池", "CNEquity"),
            ("今天的名单", "只剩幸存者"),
        ],
        "q3": "2023 三季报",
        "fy": "年报",
        "fy_red": "2023 年报",
        "early": "3 月 28 日才披露",
        "st": "*ST 示例 · 仍在交易",
        "delisted": "已退市",
        "gone": "已不在名单上",
        "rebal": "调仓日 03-15",
        "ok": "✓ 只用当时已知的数据",
        "bad": "✕ 未来函数 · 幸存者偏差",
        "prov_label": "行级溯源与复现示意：每行日线带 source、data_version、fetched_at；固定修订读取并生成读取凭证，几个月后重跑得到同一批行",
        "revs": "已发布修订",
        "pin": "固定这一版",
        "receipt": "读取凭证",
        "receipt_line": "修订 · 契约指纹 · 规则版本 · 来源",
        "rerun": "✓ 几个月后重跑，读到同一批行",
    },
    "en": {
        "res_label": "Resume illustration: the first cne sync run is cut off by a network failure; the next run fetches only the unfinished partitions, never downloads finished ones again, and publishes atomically once checks pass",
        "run1": "$ cne sync",
        "run2": "$ cne sync   # run it again",
        "cut": "✕ network drop",
        "skip": "33 finished partitions skipped",
        "publish": "✓ checks passed · #1533 published",
        "pit_label": "Avoiding look-ahead and survivorship bias in A-share backtests: by disclosure date the rebalance gets the published Q3 report, by period end it wrongly uses the unpublished annual report; historical universes keep stocks that later delisted",
        "pit_rows": [
            ("By disclosure", "CNEquity"),
            ("By period end", "common shortcut"),
            ("Universe then", "CNEquity"),
            ("Today's list", "survivors only"),
        ],
        "q3": "2023 Q3 report",
        "fy": "FY",
        "fy_red": "2023 annual",
        "early": "published 28 Mar",
        "st": "*ST Example · trading",
        "delisted": "delisted",
        "gone": "not on today's list",
        "rebal": "Rebalance 03-15",
        "ok": "✓ only what was known then",
        "bad": "✕ look-ahead · survivorship",
        "prov_label": "Provenance and replay illustration: every daily bar carries source, data_version and fetched_at; reading a pinned revision yields a read receipt, so a rerun months later returns the same rows",
        "revs": "Published revisions",
        "pin": "pin this one",
        "receipt": "Read receipt",
        "receipt_line": "revisions · contracts · rules · sources",
        "rerun": "✓ Rerun months later, same rows",
    },
}

ROWS = [  # real values from the lake
    ("600519.SH", "2024-06-26", "1489.22"),
    ("600519.SH", "2024-06-27", "1490.49"),
    ("600519.SH", "2024-06-28", "1467.39"),
    ("000001.SZ", "2024-06-28", "10.15"),
]
CHIPS = [
    ("source", "tdx_protocol"),
    ("data_version", "v2"),
    ("fetched_at", "2026-07-06 01:44 UTC"),
]
MONTHS = [
    ("2023-10", date(2023, 10, 1)),
    ("2024-01", date(2024, 1, 1)),
    ("2024-04", date(2024, 4, 1)),
]


def resume(t: dict, L: dict) -> str:
    h = 280
    names = ["daily_bars", "adj_factors", "valuation"]
    cols, cell, gap, x0, y0, cut = 18, 16, 4, 132, 36, 11
    css = appear("run1", 0.1) + appear("cut", 3.4) + appear("run2", 4.1)
    css += appear("skip", 4.2) + appear("pub", 6.6)
    cells = []
    for c in range(cols):
        at, tone = (0.4 + c * 0.26, "green") if c < cut else (4.4 + (c - cut) * 0.24, "blue")
        css += appear(f"c{c}", at)
        for r in range(len(names)):
            cells.append(
                f'  <rect class="c{c}" x="{x0 + c * (cell + gap)}" y="{y0 + r * 30}" width="{cell}" '
                f'height="{cell}" rx="4" fill="{t[tone]}"/>\n'
            )
    s = open_svg(t, h, L["res_label"], css)
    for r, n in enumerate(names):
        y = y0 + r * 30
        s.append("  " + text(x0 - 12, y + 12, n, 12, "mono m", anchor="end") + "\n")
        for c in range(cols):
            s.append(
                f'  <rect x="{x0 + c * (cell + gap)}" y="{y}" width="{cell}" height="{cell}" '
                f'rx="4" fill="{t["empty"]}"/>\n'
            )
    s.extend(cells)
    cx = x0 + cut * (cell + gap) - gap / 2
    s.append(
        f'  <g class="cut"><line x1="{cx}" y1="{y0 - 10}" x2="{cx}" y2="{y0 + 82}" '
        f'stroke="{t["red"]}" stroke-width="1.8" stroke-dasharray="4 3"/>'
        + text(cx, y0 - 16, L["cut"], 12, fill=t["red"], anchor="middle", weight=600)
        + "</g>\n"
    )
    ty = 140
    s.append(f'  <rect class="card" x="0.5" y="{ty}" width="{W - 1}" height="70" rx="12"/>\n')
    s.append("  " + text(20, ty + 29, L["run1"], 13, "mono run1", fill=t["green"]) + "\n")
    s.append("  " + text(20, ty + 53, L["run2"], 13, "mono run2", fill=t["blue"]) + "\n")
    s.append(
        f'  <g class="skip"><rect class="chip" x="0.5" y="{ty + 86}" width="236" height="34" rx="9"/>'
        + text(118, ty + 108, L["skip"], 12.5, "sans m", anchor="middle")
        + "</g>\n"
    )
    s.append(
        f'  <g class="pub"><rect x="248" y="{ty + 86}" width="{W - 248.5}" height="34" rx="9" '
        f'fill="{t["green_soft"]}" fill-opacity="0.55" stroke="{t["green"]}"/>'
        + text(
            248 + (W - 248) / 2,
            ty + 108,
            L["publish"],
            12.5,
            fill=t["green"],
            anchor="middle",
            weight=600,
        )
        + "</g>\n"
    )
    s.append("</svg>\n")
    return "".join(s)


D0, D1 = date(2023, 10, 1), date(2024, 6, 30)
AX0, AX1 = 150, W - 4


def dx(d: date) -> float:
    return AX0 + (d - D0).days / (D1 - D0).days * (AX1 - AX0)


def pit(t: dict, L: dict) -> str:
    h = 320
    rebal = dx(date(2024, 3, 15))
    css = appear("sweep", 0.6) + appear("r0", 1.6) + appear("r1", 2.4) + appear("r2", 3.2)
    css += appear("r3", 4.0) + appear("res", 5.2)
    s = open_svg(t, h, L["pit_label"], css)
    for m, d in MONTHS:
        x = dx(d)
        s.append(
            f'  <line x1="{x}" y1="22" x2="{x}" y2="232" stroke="{t["faint"]}" stroke-dasharray="2 4"/>\n'
        )
        s.append("  " + text(x + 4, 14, m, 11, "mono m") + "\n")
    for (main, sub), y in zip(L["pit_rows"], (32, 82, 140, 190), strict=True):
        s.append("  " + text(0, y + 14, main, 13.5, weight=650) + "\n")
        s.append("  " + text(0, y + 31, sub, 11, "sans m") + "\n")

    def seg(x1, x2, y, label, tone=None, dashed=False):
        if tone:
            fill, stroke, tfill, extra = t[f"{tone}_soft"], t[tone], t[tone], ' fill-opacity="0.6"'
        else:
            fill, stroke, tfill, extra = t["chip"], t["border"], t["muted"], ""
        if dashed:
            extra += ' stroke-dasharray="4 3"'
        return (
            f'<rect x="{x1 + 1}" y="{y}" width="{x2 - x1 - 2}" height="30" rx="7" fill="{fill}" '
            f'stroke="{stroke}"{extra}/>'
            + text(
                (x1 + x2) / 2,
                y + 19.5,
                label,
                11.5,
                fill=tfill,
                anchor="middle",
                weight=600 if tone else None,
            )
        )

    q3, fy = dx(date(2023, 10, 30)), dx(date(2024, 3, 28))
    s.append(
        f'  <g class="r0">{seg(q3, fy, 32, L["q3"], "green")}{seg(fy, AX1, 32, L["fy"])}</g>\n'
    )
    ye = dx(date(2023, 12, 31))
    s.append(
        f'  <g class="r1">{seg(AX0, ye, 82, L["q3"])}{seg(ye, AX1, 82, L["fy_red"], "red")}'
        + text(rebal + 8, 127, L["early"], 11, fill=t["red"])
        + "</g>\n"
    )
    dl = dx(date(2024, 5, 20))
    s.append(
        f'  <g class="r2">{seg(AX0, dl, 140, L["st"], "green")}'
        + text(dl + 6, 159.5, L["delisted"], 11.5, fill=t["red"])
        + "</g>\n"
    )
    s.append(f'  <g class="r3">{seg(AX0, AX1, 190, L["gone"], dashed=True)}</g>\n')
    s.append(
        f'  <g class="sweep"><line x1="{rebal}" y1="22" x2="{rebal}" y2="230" stroke="{t["blue"]}" '
        f'stroke-width="2"/><rect x="{rebal - 56}" y="228" width="112" height="24" rx="12" fill="{t["blue"]}"/>'
        + text(rebal, 244.5, L["rebal"], 11.5, fill="#ffffff", anchor="middle", weight=650)
        + "</g>\n"
    )
    s.append(
        f'  <g class="res"><rect x="0.5" y="272" width="270" height="34" rx="9" fill="{t["green_soft"]}" '
        f'fill-opacity="0.55" stroke="{t["green"]}"/>'
        + text(135.5, 293.5, L["ok"], 12.5, fill=t["green"], anchor="middle", weight=600)
        + f'<rect x="282" y="272" width="{W - 282.5}" height="34" rx="9" fill="{t["red_soft"]}" '
        f'fill-opacity="0.55" stroke="{t["red"]}"/>'
        + text(
            282 + (W - 282) / 2, 293.5, L["bad"], 12.5, fill=t["red"], anchor="middle", weight=600
        )
        + "</g>\n"
    )
    s.append("</svg>\n")
    return "".join(s)


def provenance(t: dict, L: dict) -> str:
    h = 340
    css = appear("hl", 0.5) + appear("p0", 1.2) + appear("p1", 1.7) + appear("p2", 2.2)
    css += appear("pin", 3.4) + appear("rc", 4.4) + appear("rr", 5.8)
    s = open_svg(t, h, L["prov_label"], css)
    s.append(f'  <rect class="card" x="0.5" y="0.5" width="{W - 1}" height="150" rx="12"/>\n')
    s.append("  " + text(18, 26, "daily_bars", 13, "mono t", weight=650) + "\n")
    xs = [18, 160, 300]
    for x, c in zip(xs, ("symbol", "trade_date", "close"), strict=True):
        s.append("  " + text(x, 50, c, 11.5, "mono m") + "\n")
    s.append(f'  <line x1="0.5" y1="60" x2="{W - 0.5}" y2="60" stroke="{t["border"]}"/>\n')
    for i, row in enumerate(ROWS):
        y = 80 + i * 20
        if i == 2:
            s.append(
                f'  <rect class="hl" x="8" y="{y - 14}" width="{W - 16}" height="20" rx="6" '
                f'fill="{t["blue_soft"]}" fill-opacity="0.7" stroke="{t["blue"]}"/>\n'
            )
        for x, v in zip(xs, row, strict=True):
            s.append("  " + text(x, y, v, 12, "mono t") + "\n")
    x = 0.5
    for i, ((k, v), wd) in enumerate(zip(CHIPS, (150, 120, W - 270), strict=True)):
        s.append(
            f'  <g class="p{i}"><path d="M{x + wd / 2 - 5} 150 L{x + wd / 2 - 5} 166" '
            f'stroke="{t["blue"]}" stroke-dasharray="3 3"/>'
            f'<rect class="chip" x="{x}" y="166" width="{wd - 10}" height="40" rx="9"/>'
            + text(x + 12, 182, k, 10.5, "mono", fill=t["blue"])
            + text(x + 12, 198, v, 12, "mono t")
            + "</g>\n"
        )
        x += wd
    ry = 256
    s.append("  " + text(0, ry - 36, L["revs"], 12, "sans m") + "\n")
    s.append(
        f'  <line x1="0" y1="{ry}" x2="230" y2="{ry}" stroke="{t["faint"]}" stroke-width="2"/>\n'
    )
    for i, rev in enumerate(("#1530", "#1531", "#1532")):
        cx = 30 + i * 85
        fill = t["purple"] if i == 1 else t["muted"]
        s.append(f'  <circle cx="{cx}" cy="{ry}" r="6" fill="{fill}"/>\n')
        s.append("  " + text(cx, ry + 24, rev, 11.5, "mono m", anchor="middle") + "\n")
    px = 115
    s.append(
        f'  <g class="pin"><path d="M{px} {ry - 8} L{px - 7} {ry - 22} A8 8 0 1 1 {px + 7} {ry - 22} Z" '
        f'fill="{t["purple"]}"/>'
        + text(px + 14, ry - 24, L["pin"], 11.5, fill=t["purple"])
        + "</g>\n"
    )
    s.append(
        f'  <g class="rc"><rect class="card" x="262" y="{ry - 34}" width="{W - 262.5}" height="66" '
        f'rx="10" stroke="{t["purple"]}"/>'
        + text(278, ry - 10, L["receipt"], 13, fill=t["purple"], weight=650)
        + text(278, ry + 10, L["receipt_line"], 11, "mono m")
        + text(278, ry + 25, "receipt_id 9f3c…", 11, "mono m")
        + "</g>\n"
    )
    s.append(
        "  " + text(0, ry + 70, L["rerun"], 13.5, "sans rr", fill=t["green"], weight=650) + "\n"
    )
    s.append("</svg>\n")
    return "".join(s)


def main() -> None:
    for name, fn in (("resume", resume), ("pit", pit), ("provenance", provenance)):
        for lang, L in TEXT.items():
            for theme, t in rf.THEMES.items():
                path = rf.OUT / f"site-{name}.{theme}.{lang}.svg"
                path.write_text(fn(t, L), encoding="utf-8")
                print(path.relative_to(rf.OUT.parents[1]))


if __name__ == "__main__":
    main()
