#!/usr/bin/env python3
"""从 R02 基准 CSV 生成三张前后对比 SVG 图（零第三方依赖）。

用法（在仓库根目录运行）：
    python3 bench/scripts/plot_r02.py
"""

from __future__ import annotations

import csv
import math
import statistics
from collections import defaultdict
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "bench" / "results"
OUT_DIR = RESULTS / "2026-12-24-r02-after"

BEFORE_CSV = RESULTS / "2026-11-28-r02-before.csv"
AFTER_CSV = RESULTS / "2026-12-24-r02-after.csv"
WRITEHOT_CSV = RESULTS / "2026-12-24-r02-writehot.csv"

REGIONS = [1, 4, 16, 64]

COLOR_OLD = "#d9534f"  # 红色：改动前 / 静态平分对照
COLOR_NEW = "#2563eb"  # 蓝色：改动后 / 共享资源
COLOR_GRID = "#e5e7eb"
COLOR_AXIS = "#6b7280"
COLOR_TEXT = "#111827"
COLOR_MUTED = "#4b5563"


def load_medians(
    path: Path,
    *,
    budget_filter: str | None = None,
    group_by: tuple[str, ...],
    metric: str,
    scale: float = 1.0,
) -> dict[tuple[str, ...], tuple[float, float, float]]:
    """按 group_by 分组，返回 (median, min, max) 乘以 scale。"""
    buckets: dict[tuple[str, ...], list[float]] = defaultdict(list)
    with path.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if budget_filter is not None and row["budget"] != budget_filter:
                continue
            raw = row[metric]
            if raw == "":
                continue
            key = tuple(row[k] for k in group_by)
            buckets[key].append(float(raw) * scale)
    return {
        k: (statistics.median(vs), min(vs), max(vs)) for k, vs in buckets.items()
    }


def nice_ceil(value: float, steps: int = 4) -> float:
    """算出一个整洁的纵轴上限。"""
    if value <= 0:
        return 1.0
    raw_step = value / steps
    mag = 10 ** math.floor(math.log10(raw_step))
    norm = raw_step / mag
    if norm <= 1.0:
        step = 1.0 * mag
    elif norm <= 1.5:
        step = 1.5 * mag
    elif norm <= 2.0:
        step = 2.0 * mag
    elif norm <= 2.5:
        step = 2.5 * mag
    elif norm <= 5.0:
        step = 5.0 * mag
    else:
        step = 10.0 * mag
    return step * math.ceil((value * 1.12) / step)


def fmt_num(val: float, decimals: int) -> str:
    if decimals == 0:
        return f"{val:.0f}"
    return f"{val:.{decimals}f}"


def render_panel(
    *,
    ox: float,
    oy: float,
    width: float,
    height: float,
    title: str,
    y_label: str,
    series: list[dict],
    y_max: float | None = None,
    decimals: int = 1,
    ticks: int = 4,
) -> list[str]:
    """渲染单个折线子图（横轴离散等距：1 / 4 / 16 / 64 region）。"""
    pad_l, pad_r, pad_t, pad_b = 64.0, 28.0, 42.0, 46.0
    pw = width - pad_l - pad_r
    ph = height - pad_t - pad_b
    x0, y0 = ox + pad_l, oy + pad_t

    all_vals = [v for s in series for (v, _, _) in s["points"]]
    ymax = y_max if y_max is not None else nice_ceil(max(all_vals, default=1.0), ticks)

    def map_x(idx: int) -> float:
        if len(REGIONS) == 1:
            return x0 + pw / 2
        return x0 + pw * (0.08 + 0.84 * idx / (len(REGIONS) - 1))

    def map_y(val: float) -> float:
        ratio = max(0.0, min(1.0, val / ymax)) if ymax > 0 else 0.0
        return y0 + ph * (1.0 - ratio)

    els: list[str] = []
    # 子图标题
    els.append(
        f'<text x="{ox + width / 2:.1f}" y="{oy + 22:.1f}" '
        f'text-anchor="middle" font-size="14" font-weight="600" fill="{COLOR_TEXT}">'
        f"{escape(title)}</text>"
    )

    # 网格与纵轴刻度
    for i in range(ticks + 1):
        v = ymax * i / ticks
        yy = map_y(v)
        stroke = COLOR_AXIS if i == 0 else COLOR_GRID
        dash = "" if i == 0 else ' stroke-dasharray="3,3"'
        els.append(
            f'<line x1="{x0:.1f}" y1="{yy:.1f}" x2="{x0 + pw:.1f}" y2="{yy:.1f}" '
            f'stroke="{stroke}" stroke-width="1"{dash}/>'
        )
        els.append(
            f'<text x="{x0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" '
            f'font-size="11" fill="{COLOR_MUTED}">{fmt_num(v, decimals)}</text>'
        )

    # 纵轴竖线与标签
    els.append(
        f'<line x1="{x0:.1f}" y1="{y0:.1f}" x2="{x0:.1f}" y2="{y0 + ph:.1f}" '
        f'stroke="{COLOR_AXIS}" stroke-width="1"/>'
    )
    els.append(
        f'<text x="{ox + 16:.1f}" y="{y0 + ph / 2:.1f}" text-anchor="middle" '
        f'font-size="11" fill="{COLOR_MUTED}" '
        f'transform="rotate(-90 {ox + 16:.1f} {y0 + ph / 2:.1f})">{escape(y_label)}</text>'
    )

    # 横轴刻度与标签
    for idx, reg in enumerate(REGIONS):
        xx = map_x(idx)
        els.append(
            f'<line x1="{xx:.1f}" y1="{y0 + ph:.1f}" x2="{xx:.1f}" y2="{y0 + ph + 5:.1f}" '
            f'stroke="{COLOR_AXIS}" stroke-width="1"/>'
        )
        els.append(
            f'<text x="{xx:.1f}" y="{y0 + ph + 20:.1f}" text-anchor="middle" '
            f'font-size="11" fill="{COLOR_MUTED}">{reg}</text>'
        )
    els.append(
        f'<text x="{x0 + pw / 2:.1f}" y="{oy + height - 6:.1f}" text-anchor="middle" '
        f'font-size="11" fill="{COLOR_MUTED}">region 数</text>'
    )

    # 数据折线、误差范围与数值标注
    # 两条线在同一点接近时自动错开标签上下位置，避免重叠。
    ys_by_series = [[map_y(v) for (v, _, _) in s["points"]] for s in series]

    for s_idx, s in enumerate(series):
        color = s["color"]
        dash = s.get("dash", "")
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        pts = [(map_x(i), map_y(v)) for i, (v, _, _) in enumerate(s["points"])]
        poly = " ".join(f"{x:.1f},{y:.1f}" for x, y in pts)
        els.append(
            f'<polyline fill="none" stroke="{color}" stroke-width="2.4"{dash_attr} points="{poly}"/>'
        )

        for i, ((val, vmin, vmax), (x, y)) in enumerate(zip(s["points"], pts)):
            # 3 次重复的 min-max 细误差棒
            y_lo, y_hi = map_y(vmin), map_y(vmax)
            if abs(y_lo - y_hi) >= 2.0:
                els.append(
                    f'<line x1="{x:.1f}" y1="{y_hi:.1f}" x2="{x:.1f}" y2="{y_lo:.1f}" '
                    f'stroke="{color}" stroke-width="1.2" opacity="0.55"/>'
                )
            els.append(
                f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4.2" fill="#ffffff" '
                f'stroke="{color}" stroke-width="2.2"/>'
            )

            # 智能决定文字放点上方还是下方；避免贴近底轴时两系列标签重叠
            dx = 0.0
            place_above = True
            if len(series) == 2:
                other_y = ys_by_series[1 - s_idx][i]
                if y > other_y and abs(y - other_y) < 34:
                    place_above = False
                elif y == other_y and s_idx == 1:
                    place_above = False
            if y < y0 + 18:
                place_above = False
            if y > y0 + ph - 16:
                # 紧贴底轴时不能往轴线下挤：把两条线的标签分别置于上方与更上方，或左右错开
                place_above = True
                if len(series) == 2:
                    other_y = ys_by_series[1 - s_idx][i]
                    if abs(y - other_y) < 18:
                        if y < other_y:
                            dy_extra = -14.0
                        elif y > other_y:
                            dy_extra = 0.0
                        else:
                            dx = -11.0 if s_idx == 0 else 11.0
                            dy_extra = 0.0
                    else:
                        dy_extra = 0.0
                else:
                    dy_extra = 0.0
            else:
                dy_extra = 0.0

            dy = (-9.0 if place_above else 16.0) + dy_extra
            label_text = fmt_num(val, decimals)
            els.append(
                f'<text x="{x + dx:.1f}" y="{y + dy:.1f}" text-anchor="middle" '
                f'font-size="11" font-weight="600" fill="{color}">{label_text}</text>'
            )

    return els


def render_two_panel_svg(
    *,
    filename: str,
    main_title: str,
    subtitle: str,
    legend: list[tuple[str, str, str]],
    left: dict,
    right: dict,
) -> Path:
    W, H = 920.0, 390.0
    panel_w, panel_h = 435.0, 290.0
    top_y = 84.0

    els: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{int(W)}" height="{int(H)}" '
        f'viewBox="0 0 {int(W)} {int(H)}" '
        f'style="font-family: -apple-system, BlinkMacSystemFont, \'Segoe UI\', \'PingFang SC\', \'Hiragino Sans GB\', sans-serif;">',
        f'<rect x="0.5" y="0.5" width="{W - 1:.1f}" height="{H - 1:.1f}" rx="10" '
        f'fill="#ffffff" stroke="#e5e7eb" stroke-width="1"/>',
        f'<text x="24" y="30" font-size="16" font-weight="700" fill="{COLOR_TEXT}">'
        f"{escape(main_title)}</text>",
        f'<text x="24" y="50" font-size="12" fill="{COLOR_MUTED}">'
        f"{escape(subtitle)}</text>",
    ]

    # 右上角图例
    lx = W - 24.0
    for label, color, dash in reversed(legend):
        text_w = sum(12.0 if ord(ch) > 127 else 6.8 for ch in label)
        lx -= text_w
        els.append(
            f'<text x="{lx:.1f}" y="30" font-size="12" fill="{COLOR_TEXT}">{escape(label)}</text>'
        )
        lx -= 28.0
        dash_attr = f' stroke-dasharray="{dash}"' if dash else ""
        els.append(
            f'<line x1="{lx:.1f}" y1="26" x2="{lx + 22:.1f}" y2="26" '
            f'stroke="{color}" stroke-width="2.5"{dash_attr}/>'
        )
        els.append(
            f'<circle cx="{lx + 11:.1f}" cy="26" r="3.5" fill="#ffffff" '
            f'stroke="{color}" stroke-width="2"/>'
        )
        lx -= 18.0

    # 分隔线
    els.append(
        f'<line x1="24" y1="64" x2="{W - 24:.1f}" y2="64" stroke="#f3f4f6" stroke-width="1"/>'
    )

    els.extend(render_panel(ox=16.0, oy=top_y, width=panel_w, height=panel_h, **left))
    els.extend(
        render_panel(ox=468.0, oy=top_y, width=panel_w, height=panel_h, **right)
    )
    els.append("</svg>")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    out = OUT_DIR / filename
    out.write_text("\n".join(els) + "\n", encoding="utf-8")
    return out


def main() -> None:
    # 1. 共享块缓存：readhot 吞吐与读盘块数
    b_ops = load_medians(
        BEFORE_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="ops_per_s",
        scale=1e-4,  # 万次/s
    )
    a_ops = load_medians(
        AFTER_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="ops_per_s",
        scale=1e-4,
    )
    b_blk = load_medians(
        BEFORE_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="blocks_read_per_get",
    )
    a_blk = load_medians(
        AFTER_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="blocks_read_per_get",
    )

    p1 = render_two_panel_svg(
        filename="r02-readhot-cache.svg",
        main_title="R02 共享块缓存对比：热点点查（readhot，split 16 MB 缓存）",
        subtitle="200 万条 / 4 线程 / 90% 点查落前 10% key；每格 3 次取中位数（竖线为 min-max）",
        legend=[
            ("R02 之前（按 region 平分）", COLOR_OLD, "6,4"),
            ("R02 之后（全引擎共享）", COLOR_NEW, ""),
        ],
        left=dict(
            title="热点读吞吐（越高越好）",
            y_label="万次 / 秒",
            decimals=0,
            y_max=180.0,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [b_ops[("readhot", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [a_ops[("readhot", str(r))] for r in REGIONS],
                },
            ],
        ),
        right=dict(
            title="每次点查读盘块数（越低越好）",
            y_label="块 / 次",
            decimals=2,
            y_max=1.0,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [b_blk[("readhot", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [a_blk[("readhot", str(r))] for r in REGIONS],
                },
            ],
        ),
    )

    # 2. 共享线程池与事件唤醒：线程数与空闲 CPU
    b_thr = load_medians(
        BEFORE_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="threads_after",
    )
    a_thr = load_medians(
        AFTER_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="threads_after",
    )
    b_cpu = load_medians(
        BEFORE_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="cpu_s",
        scale=1000.0,  # ms
    )
    a_cpu = load_medians(
        AFTER_CSV,
        budget_filter="split",
        group_by=("workload", "regions"),
        metric="cpu_s",
        scale=1000.0,
    )

    p2 = render_two_panel_svg(
        filename="r02-threads-idle.svg",
        main_title="R02 共享线程池与事件唤醒对比：空闲 5 秒（idle）",
        subtitle="去掉每 region 独立 50 ms 轮询线程后，线程数恒定为 5、空闲 CPU 接近 0",
        legend=[
            ("R02 之前（每 region 2 线程）", COLOR_OLD, "6,4"),
            ("R02 之后（共享 1+1 池）", COLOR_NEW, ""),
        ],
        left=dict(
            title="进程线程数（越低越省）",
            y_label="线程数",
            decimals=0,
            y_max=160.0,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [b_thr[("idle", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [a_thr[("idle", str(r))] for r in REGIONS],
                },
            ],
        ),
        right=dict(
            title="空闲 5 秒 CPU 时间（越低越好）",
            y_label="毫秒 (ms)",
            decimals=1,
            y_max=160.0,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [b_cpu[("idle", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [a_cpu[("idle", str(r))] for r in REGIONS],
                },
            ],
        ),
    )

    # 3. memtable 全局额度：writehot 写放大与磁盘写入量
    w_wa = load_medians(
        WRITEHOT_CSV,
        group_by=("budget", "regions"),
        metric="write_amp",
    )
    w_disk = load_medians(
        WRITEHOT_CSV,
        group_by=("budget", "regions"),
        metric="disk_bytes",
        scale=1e-6,  # MB (10^6 bytes)
    )

    p3 = render_two_panel_svg(
        filename="r02-writehot-memtable.svg",
        main_title="R02 memtable 全局额度对比：热点写入（writehot，64 MB 总额度）",
        subtitle="同版本对比：90% 写入落前 10% key；4/16 region 显著降写放大，64 region 暴露冷表占低水位边界",
        legend=[
            ("静态平分（split-static）", COLOR_OLD, "6,4"),
            ("全局额度（split）", COLOR_NEW, ""),
        ],
        left=dict(
            title="写放大（越低越好）",
            y_label="写放大倍数",
            decimals=2,
            y_max=2.6,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [w_wa[("split-static", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [w_wa[("split", str(r))] for r in REGIONS],
                },
            ],
        ),
        right=dict(
            title="磁盘总写入量（越低越好）",
            y_label="MB（10^6 字节）",
            decimals=0,
            y_max=600.0,
            series=[
                {
                    "color": COLOR_OLD,
                    "dash": "6,4",
                    "points": [w_disk[("split-static", str(r))] for r in REGIONS],
                },
                {
                    "color": COLOR_NEW,
                    "points": [w_disk[("split", str(r))] for r in REGIONS],
                },
            ],
        ),
    )

    print("Generated SVGs:")
    for p in (p1, p2, p3):
        print(" ", p.relative_to(ROOT))


if __name__ == "__main__":
    main()
