#!/usr/bin/env python3
"""「沿均线上涨 + 多头并列」日K形态识别器——旁路只读，纯标准库，无网络无副作用。

形态来源：用户提供的日K线图及补充定义「沿均线上涨、多头并列」——
启动初期连续 3 根实体齐整的并列小阳，价格依托 MA5 阶梯上行、回踩不破 MA10，
均线由粘合转 MA5>MA10>MA20>MA30 多头排列，随后温和放量加速。

本模块不做任何行情获取，也不改线上选池；输入为按日期升序的日K线字典列表，
输出是否符合形态、所处阶段（启动初段 / 加速段 / 不符合）与逐条判据。

重要区分：
  启动初段（图中 1~3 号小阳）：低振幅、实体饱满、均线刚转多头、乖离温和
  加速段（图中 5~8 号大阳）：高振幅、高波动，落在平台 R1/R2 排除区
因此只有「启动初段」才是可考虑的相对低风险形态，加速段必须排除。

用法：
  python3 pattern_scan.py --self-test
  python3 pattern_scan.py --scan <日K面板.json> --out <形态清单.json>
"""

from __future__ import annotations

import argparse
import json
import statistics as st
from pathlib import Path

# 事前固定的形态阈值（非寻优得到，须经独立影子样本验收后方可启用）
DEFAULT = {
    "n_bars": 30,              # 至少需要 30 根日K以计算 MA30
    "min_body_pct": 0.8,       # 单根阳线实体涨幅下限 %
    "min_body_ratio": 0.55,    # 实体 / (high-low) 下限，剔除长影线
    "max_upper_shadow": 0.40,  # 上影 / 实体 上限
    "max_open_gap_pct": 1.5,   # 第2/3根开盘与前收偏离上限 %（并列推进）
    "max_close_jump_pct": 4.0, # 单根收盘涨幅上限 %（排除加速大阳）
    "bias20_min": 0.0,         # (close-MA20)/MA20 下限 %
    "bias20_max": 10.0,        # 乖离上限 %（图中 7.36 在此区间内）
    "max_bias5_pct": 3.5,      # 沿均线上涨：收盘距 MA5 上限 %（贴线，不脱离均线）
    "max_ma10_break_pct": 1.0, # 沿均线上涨：回踩允许跌破 MA10 的容忍度 %
    "ma5_slope_max_pct": 5.0,  # MA5 5 日斜率上限 %（排除陡峭加速）
    "max_body_pct_spread": 2.0,# 多头并列：3 根实体涨幅极差上限 pp
    "max_body_pct_ratio": 2.0, # 多头并列：3 根实体最大/最小比上限
    "vr_min": 0.9,             # 温和放量下限
    "vr_max": 3.0,             # 温和放量上限，排除天量
    "accel_body_pct": 4.0,     # 后续加速段单根实体起点 %
}


def ma(vals, n):
    return sum(vals[-n:]) / n if len(vals) >= n else None


def bar_metrics(b):
    o, c, h, l = float(b["open"]), float(b["close"]), float(b["high"]), float(b["low"])
    rng = h - l
    body = c - o
    return {
        "open": o, "close": c, "high": h, "low": l,
        "up": body > 0,
        "body_pct": body / o * 100 if o > 0 else 0.0,
        "body_ratio": abs(body) / rng if rng > 0 else 0.0,
        "upper_shadow": (h - max(o, c)) / abs(body) if body > 0 else float("inf"),
        "lower_shadow": (min(o, c) - l) / abs(body) if body > 0 else float("inf"),
        "amp_pct": rng / (b.get("prev_close") or o) * 100 if (b.get("prev_close") or o) > 0 else 0.0,
    }


def ma_bullish(bars):
    """MA5 > MA10 > MA20 > MA30 且 MA5/MA10 上行、MA20 走平/上行。"""
    c = [float(b["close"]) for b in bars]
    if len(c) < 31:
        return False, {}
    m5, m10, m20, m30 = ma(c, 5), ma(c, 10), ma(c, 20), ma(c, 30)
    m5_prev = sum(c[-6:-1]) / 5
    m10_prev = sum(c[-11:-1]) / 10
    m20_prev = sum(c[-21:-1]) / 20
    ok = ((m5 > m10 > m20 > m30) and (m5 >= m5_prev) and (m10 >= m10_prev)
          and (m20 >= m20_prev))
    return ok, {"MA5": round(m5, 3), "MA10": round(m10, 3),
                "MA20": round(m20, 3), "MA30": round(m30, 3),
                "ma5_slope_up": bool(m5 >= m5_prev),
                "ma10_slope_up": bool(m10 >= m10_prev),
                "ma20_slope_up": bool(m20 >= m20_prev)}


def ride_along_ma(bars, cfg=DEFAULT):
    """「沿均线上涨」：近 3 日收盘贴 MA5 上方、回踩不破 MA10、低点抬高、MA5 斜率温和。"""
    c = [float(b["close"]) for b in bars]
    if len(c) < 31:
        return False, {"reasons": ["insufficient_bars"]}
    m5, m10 = ma(c, 5), ma(c, 10)
    m5_5ago = sum(c[-10:-5]) / 5
    last3, prev3 = bars[-3:], bars[-6:-3]
    reasons = []
    bias5 = (c[-1] - m5) / m5 * 100
    slope5 = (m5 / m5_5ago - 1) * 100 if m5_5ago > 0 else float("inf")
    for i, b in enumerate(last3):
        cl = float(b["close"])
        if cl < m5 * (1 - 0.002):  # 容 0.2% 数值抖动
            reasons.append(f"bar{i+1}_close_below_ma5")
        if float(b["low"]) < m10 * (1 - cfg["max_ma10_break_pct"] / 100):
            reasons.append(f"bar{i+1}_break_ma10")
    if bias5 > cfg["max_bias5_pct"] or bias5 < 0:
        reasons.append("bias5_out_of_range")
    if slope5 <= 0 or slope5 > cfg["ma5_slope_max_pct"]:
        reasons.append("ma5_slope_not_mild")
    if min(float(b["low"]) for b in last3) < min(float(b["low"]) for b in prev3):
        reasons.append("low_not_higher")
    return len(reasons) == 0, {
        "reasons": reasons,
        "bias5_pct": round(bias5, 2),
        "ma5_5day_slope_pct": round(slope5, 2),
        "close_above_ma5": [round(float(b["close"]) / m5 - 1, 4) for b in last3],
        "low_vs_ma10": [round(float(b["low"]) / m10 - 1, 4) for b in last3],
    }


def three_parallel_bull(bars, cfg=DEFAULT):
    """识别末尾 3 根是否为「多头并列上涨」启动日。"""
    if len(bars) < 3:
        return False, {}
    last3 = [bar_metrics(b) for b in bars[-3:]]
    reasons = []
    for i, m in enumerate(last3):
        if not m["up"]:
            reasons.append(f"bar{i+1}_not_yang")
        if m["body_pct"] < cfg["min_body_pct"]:
            reasons.append(f"bar{i+1}_body_too_small")
        if m["body_ratio"] < cfg["min_body_ratio"]:
            reasons.append(f"bar{i+1}_shadow_too_long")
        if m["upper_shadow"] > cfg["max_upper_shadow"]:
            reasons.append(f"bar{i+1}_upper_shadow_too_long")
        if m["body_pct"] > cfg["max_close_jump_pct"]:
            reasons.append(f"bar{i+1}_accel_not_start")
    for i in (1, 2):
        gap = abs(last3[i]["open"] - last3[i - 1]["close"]) / last3[i - 1]["close"] * 100
        if gap > cfg["max_open_gap_pct"]:
            reasons.append(f"bar{i+1}_open_gap_too_large")
        if last3[i]["close"] <= last3[i - 1]["close"]:
            reasons.append(f"bar{i+1}_close_not_higher")
    bodies = [m["body_pct"] for m in last3]
    spread = max(bodies) - min(bodies)
    ratio = max(bodies) / min(bodies) if min(bodies) > 0 else float("inf")
    uniform = spread <= cfg["max_body_pct_spread"] and ratio <= cfg["max_body_pct_ratio"]
    if not uniform:
        reasons.append("body_not_uniform")
    return len(reasons) == 0, {"reasons": reasons,
                               "body_pct": [round(x, 2) for x in bodies],
                               "body_spread_pp": round(spread, 2),
                               "body_ratio_max_min": round(ratio, 2),
                               "body_uniform": uniform,
                               "body_ratio": [round(m["body_ratio"], 2) for m in last3],
                               "amp_pct": [round(m["amp_pct"], 2) for m in last3]}


def classify(bars, cfg=DEFAULT):
    """综合判定：是否启动初段 / 加速段 / 不符合，并附逐条判据。"""
    n = len(bars)
    if n < cfg["n_bars"] + 1:
        return {"verdict": "insufficient_bars", "n_bars": n, "need": cfg["n_bars"] + 1}
    bull, ma_info = ma_bullish(bars)
    ride, ride_info = ride_along_ma(bars, cfg)
    tri, tri_info = three_parallel_bull(bars, cfg)
    c = [float(b["close"]) for b in bars]
    v = [float(b.get("volume", 0)) for b in bars]
    bias20 = (c[-1] - ma(c, 20)) / ma(c, 20) * 100
    vr = (sum(v[-3:]) / 3) / (sum(v[-20:-3]) / 17) if len(v) >= 20 and sum(v[-20:-3]) > 0 else None
    m_last = bar_metrics(bars[-1])

    checks = {
        "three_parallel_bull": tri,
        "parallel_body_uniform": tri_info.get("body_uniform", False),
        "ma_bull_alignment": bull,
        "ride_along_ma": ride,
        "bias20_in_range": cfg["bias20_min"] <= bias20 <= cfg["bias20_max"],
        "volume_mild": bool(vr is not None and cfg["vr_min"] <= vr <= cfg["vr_max"]),
        "not_extreme_amp": m_last["amp_pct"] <= 8.0,
    }
    # 加速段判定：3 连阳规则不满足，但均线多头 + 大幅实体 + 高乖离/高量
    accel = (bull and m_last["body_pct"] >= cfg["accel_body_pct"]
             and (bias20 > cfg["bias20_max"] or (vr is not None and vr > cfg["vr_max"])))

    if all(checks.values()):
        verdict = "start_parallel_bull"   # 启动初段：可进入形态观察名单
    elif accel:
        verdict = "acceleration_exclude"  # 加速段：按 R1/R2 排除，不得作为高概率买点
    else:
        verdict = "not_match"

    return {
        "verdict": verdict,
        "n_bars": n,
        "checks": checks,
        "ma": ma_info,
        "ride_along_ma": ride_info,
        "three_bars": tri_info,
        "bias20_pct": round(bias20, 2),
        "vr3_vs_17": round(vr, 2) if vr is not None else None,
        "last_bar_amp_pct": round(m_last["amp_pct"], 2),
        "last_bar_body_pct": round(m_last["body_pct"], 2),
    }


def scan(panel, cfg=DEFAULT):
    """panel: {code: [bar,...]} 或 [{"code":..., "bars":[...]}]。"""
    items = []
    if isinstance(panel, dict) and "stocks" in panel:
        panel = panel["stocks"]
    iterable = panel.items() if isinstance(panel, dict) else ((x["code"], x["bars"]) for x in panel)
    for code, bars in iterable:
        r = classify(bars, cfg)
        r["code"] = code
        items.append(r)
    count = {}
    for r in items:
        count[r["verdict"]] = count.get(r["verdict"], 0) + 1
    return {"n_stocks": len(items), "counts": count, "items": items}


def _synth_bars():
    """合成日K，仅用于 --self-test 逻辑自检，绝不用于实证结论。"""
    bars = []
    c = 4.0
    for i in range(29):
        bars.append({"open": c, "close": c, "high": c + 0.02, "low": c - 0.02, "volume": 100})
    # 连续 3 根并列小阳 + 温和放量
    for o, cl, vol in [(4.02, 4.06, 120), (4.06, 4.10, 130), (4.10, 4.14, 140)]:
        bars.append({"open": o, "close": cl, "high": cl + 0.01, "low": o - 0.01, "volume": vol})
    return bars


def self_test():
    bars = _synth_bars()
    r = classify(bars)
    assert r["verdict"] == "start_parallel_bull", r
    assert r["checks"]["three_parallel_bull"] and r["checks"]["ma_bull_alignment"]
    # 第 3 根改为长上影 -> 不再符合并列
    bad = [dict(b) for b in bars]
    bad[-1]["high"] = bad[-1]["close"] * 1.06
    assert classify(bad)["checks"]["three_parallel_bull"] is False
    # 第 3 根改大阳 + 高乖离 -> 加速段排除
    acc = [dict(b) for b in bars]
    acc[-1]["close"] = acc[-1]["open"] * 1.08
    acc[-1]["high"] = acc[-1]["close"] * 1.005
    acc[-1]["volume"] = 2000
    assert classify(acc)["verdict"] == "acceleration_exclude", classify(acc)
    # 不足 31 根 -> insufficient_bars
    assert classify(bars[:10])["verdict"] == "insufficient_bars"
    # 空面板
    assert scan({})["counts"] == {}
    # 脱离 MA5 贴线 -> ride_along_ma 不通过
    off = [dict(b) for b in bars]
    off[-1] = {"open": 4.223, "close": 4.265, "high": 4.28, "low": 4.21, "volume": 140}
    ok, info = ride_along_ma(off)
    assert (not ok) and "bias5_out_of_range" in info["reasons"], info
    assert classify(off)["verdict"] == "not_match"
    # 回踩有效跌破 MA10 -> 不是「沿均线上涨」
    brk = [dict(b) for b in bars]
    brk[-1]["low"] = 3.90
    ok, info = ride_along_ma(brk)
    assert (not ok) and "bar3_break_ma10" in info["reasons"], info
    # 实体不齐整（一大两小）-> 不是「多头并列」
    uneven = [dict(b) for b in bars]
    uneven[-2]["close"] = 4.20
    uneven[-2]["high"] = 4.21
    uneven[-1] = {"open": 4.20, "close": 4.24, "high": 4.25, "low": 4.19, "volume": 140}
    r = classify(uneven)
    assert r["checks"]["parallel_body_uniform"] is False
    assert r["checks"]["three_parallel_bull"] is False
    # 多只面板计数
    assert scan({"A": bars, "B": acc})["counts"] == {
        "start_parallel_bull": 1, "acceleration_exclude": 1}
    return 10


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--scan", metavar="PANEL_JSON")
    ap.add_argument("--out", metavar="PATH")
    a = ap.parse_args()
    if a.self_test:
        print(f"SELF-TEST OK: {self_test()} groups")
        return
    if not a.scan:
        ap.error("need --self-test or --scan")
    res = scan(json.loads(Path(a.scan).read_text(encoding="utf-8")))
    text = json.dumps(res, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).write_text(text, encoding="utf-8")
        print("written", a.out, len(text), "chars")
    else:
        print(text)


if __name__ == "__main__":
    main()
