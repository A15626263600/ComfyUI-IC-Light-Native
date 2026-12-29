#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""平台预测治理层（旁路模块，不读写、不修改任何线上权重与阈值）。

定位：把「平台预测」从单一概率数值升级为
    口径契约 -> 概率校准 -> 排序质量 -> 准入护栏 -> 漂移监控
五段可验证闭环。所有函数只接受调用方传入的观测数据，纯函数、无网络、无副作用，
可直接嵌入现有 limitup_ai / app-with-alpha / concept_sidecar 的盘后链路做影子评估。

设计约束（与《平台维护记录与优化台账》第 8 节一致）：
  1. 线上准入硬门槛缺一不可；样本不足时只积累不调权。
  2. 不做全样本挑冠军后直接上线；必须配随机/循环平移对照与多重检验校正。
  3. 滚动 OOS 看拼接逐日配对 t，不只看窗口胜率。
  4. 报告时段衰减与扣除 10~30bp 成本后的净超额。
  5. 防前视：信号只用 <= t 的数据，分位数阈值只用滚动历史窗口。

用法：
  python3 prediction_governance.py --self-test
  python3 prediction_governance.py --diagnose <snapshot目录> --out diagnose.json
"""
from __future__ import annotations

import argparse
import json
import math
import os
import statistics
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

# ---------------------------------------------------------------------------
# 0. 口径契约：解决「多口径并存、指标不可横向比较」
# ---------------------------------------------------------------------------

OBJECTIVES: Dict[str, Dict[str, object]] = {
    "next_open_to_close_up": {
        "label": "低吸口径（平台主模型现行目标）",
        "entry": "t+1 开盘", "exit": "t+1 收盘",
        "hit": "收益 > 0，剔除 t+1 一字板",
        "tradable": True, "lookahead_safe": True,
        "note": "model_config.json objective.name；prob_calibrated 以此为目标",
    },
    "close_to_next_close": {
        "label": "隔夜口径（旧评估口径）",
        "entry": "t 收盘", "exit": "t+1 收盘",
        "hit": "t+1 收盘价 > t 收盘价",
        "tradable": False, "lookahead_safe": False,
        "note": "涨停价买入通常不可成交；仅留档对照，不与低吸口径混算 Brier",
    },
    "promote": {
        "label": "晋级事件（独立事件）",
        "entry": "t 收盘", "exit": "t+1 收盘",
        "hit": "t+1 再度涨停（N 板 -> N+1 板）",
        "tradable": False, "lookahead_safe": False,
        "note": "与「次日上涨」是不同事件，必须独立建模、独立校准，禁止互借先验",
    },
    "limitup_ai_hit": {
        "label": "连板 AI 命中判定（现行实现）",
        "entry": "t 收盘涨停价", "exit": "t+1 收盘 / 盘中最高",
        "hit": "次日收盘为正 或 盘中最高涨幅 >= 9.5%",
        "tradable": False, "lookahead_safe": False,
        "note": "verify.py：买入价取涨停价不可成交；命中判定用了日内最高价（路径信息）",
    },
    "score_as_probability": {
        "label": "相对评分冒充概率（应废弃）",
        "entry": "-", "exit": "-", "hit": "-",
        "tradable": False, "lookahead_safe": False,
        "note": "limitup_ai/verify.py stats() 用 score/100 算 Brier；评分不是概率，该 Brier 无解释力",
    },
}

TRADABLE_OBJECTIVES = [k for k, v in OBJECTIVES.items() if v["tradable"]]


def assert_same_objective(*names: str) -> None:
    """任何跨模块的指标比较前必须调用；口径不同直接拒绝，避免假阳性结论。"""
    specs = {json.dumps(OBJECTIVES[n], ensure_ascii=False, sort_keys=True)
             for n in names if n in OBJECTIVES}
    if len(specs) > 1:
        raise ValueError("口径不一致，禁止横向比较：" + ", ".join(names))
    bad = [n for n in names if not OBJECTIVES.get(n, {}).get("lookahead_safe")]
    if bad:
        raise ValueError("含前视/不可成交口径，仅可留档不能用于准入：" + ", ".join(bad))


# ---------------------------------------------------------------------------
# 1. 统计原语
# ---------------------------------------------------------------------------

def paired_t(series: Sequence[float]) -> float:
    """逐日增量序列的配对 t（台账 8.1 要求 >= 3.0）。"""
    x = [float(v) for v in series]
    n = len(x)
    if n < 2:
        return 0.0
    sd = statistics.stdev(x)
    return statistics.fmean(x) / (sd / math.sqrt(n)) if sd > 0 else 0.0


def newey_west_t(series: Sequence[float], lags: int = 5) -> float:
    """Newey-West HAC t，用于多日持有造成重叠收益的情形（台账 8.1 注）。"""
    x = [float(v) for v in series]
    n = len(x)
    if n < 2:
        return 0.0
    m = statistics.fmean(x)
    d = [v - m for v in x]
    gamma0 = sum(v * v for v in d) / n
    var = gamma0
    for L in range(1, min(lags, n - 1) + 1):
        gamma = sum(d[i] * d[i + L] for i in range(n - L)) / n
        var += 2 * (1 - L / (lags + 1)) * gamma
    var = max(var, 1e-12)
    return m / math.sqrt(var / n)


def wilson_ci(k: int, n: int, z: float = 1.96) -> Tuple[float, float]:
    """二项命中率的 Wilson 95% 区间，小样本下比正态近似稳健。"""
    if n <= 0:
        return (0.0, 0.0)
    p = k / n
    den = 1 + z * z / n
    c = (p + z * z / (2 * n)) / den
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return (max(0.0, c - h), min(1.0, c + h))


def spearman(a: Sequence[float], b: Sequence[float]) -> float:
    """秩相关（RankIC），用于评估「相对评分」的排序质量而非概率数值。"""
    def ranks(v: Sequence[float]) -> List[float]:
        order = sorted(range(len(v)), key=lambda i: v[i])
        r = [0.0] * len(v)
        i = 0
        while i < len(order):
            j = i
            while j + 1 < len(order) and v[order[j + 1]] == v[order[i]]:
                j += 1
            avg = (i + j) / 2 + 1
            for k in range(i, j + 1):
                r[order[k]] = avg
            i = j + 1
        return r
    if len(a) != len(b) or len(a) < 2:
        return 0.0
    ra, rb = ranks(a), ranks(b)
    ma, mb = statistics.fmean(ra), statistics.fmean(rb)
    num = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    da = math.sqrt(sum((x - ma) ** 2 for x in ra))
    db = math.sqrt(sum((y - mb) ** 2 for y in rb))
    return num / (da * db) if da > 0 and db > 0 else 0.0


# ---------------------------------------------------------------------------
# 2. 概率校准：Brier 分解 / 校准曲线 / 保序回归 + 样本量收缩
# ---------------------------------------------------------------------------

def brier_decomposition(probs: Sequence[float], outcomes: Sequence[int],
                        bins: int = 10) -> Dict[str, float]:
    """Murphy 分解：Brier = 可靠性 - 分辨率 + 不确定性。

    reliability 越小越好（校准误差）；resolution 越大越好（区分度）；
    uncertainty 由标签基础率决定，模型不可改变。
    """
    p = [float(v) for v in probs]
    y = [float(v) for v in outcomes]
    if len(p) != len(y) or not p:
        raise ValueError("probs 与 outcomes 长度必须一致且非空")
    n = len(p)
    base = statistics.fmean(y)
    edges = [i / bins for i in range(bins + 1)]
    idx = [min(bins - 1, max(0, int(float(v) * bins))) for v in p]
    rel = res = 0.0
    bin_pred: Dict[int, float] = {}
    for b in range(bins):
        members = [y[i] for i in range(n) if idx[i] == b]
        if not members:
            continue
        pb = statistics.fmean([p[i] for i in range(n) if idx[i] == b])
        bin_pred[b] = pb
        mb = statistics.fmean(members)
        rel += len(members) * (pb - mb) ** 2
        res += len(members) * (mb - base) ** 2
    rel /= n
    res /= n
    brier = statistics.fmean((p[i] - y[i]) ** 2 for i in range(n))
    # Murphy 分解严格对应「桶中心化预测」的 Brier；与原始 Brier 的差额为桶内方差
    brier_binned = statistics.fmean(
        (bin_pred[idx[i]] - y[i]) ** 2 for i in range(n) if idx[i] in bin_pred)
    return {
        "n": n, "brier": round(brier, 6), "brier_binned": round(brier_binned, 6),
        "within_bin_variance": round(brier - brier_binned, 6),
        "reliability": round(rel, 6), "resolution": round(res, 6),
        "uncertainty": round(base * (1 - base), 6),
        "base_rate": round(base, 6),
        "overconfidence_pp": round((statistics.fmean(p) - base) * 100, 3),
        "prob_std": round(statistics.pstdev(p), 6),
    }


def calibration_curve(probs: Sequence[float], outcomes: Sequence[int],
                      bins: int = 10) -> List[Dict[str, float]]:
    """分桶校准表：每桶预测均值、实际频率、样本数、偏差。"""
    p = [float(v) for v in probs]
    y = [float(v) for v in outcomes]
    n = len(p)
    base = statistics.fmean(y) if n else 0.0
    out = []
    for b in range(bins):
        ids = [i for i in range(n) if min(bins - 1, int(p[i] * bins)) == b]
        if not ids:
            continue
        mp = statistics.fmean(p[i] for i in ids)
        act = statistics.fmean(y[i] for i in ids)
        out.append({"bucket": b, "n": len(ids), "mean_pred": round(mp, 4),
                    "actual": round(act, 4), "gap_pp": round((mp - act) * 100, 2),
                    "base_rate": round(base, 4)})
    return out


def isotonic_fit(probs: Sequence[float], outcomes: Sequence[int],
                 prior_strength: float = 100.0) -> List[Dict[str, float]]:
    """PAVA 保序回归 + 向基础率的样本量收缩，产出可用的校准映射表。

    先按预测值升序做加权 PAVA 保证单调（不引入反向过拟合），
    再按 p = (n*p_bin + k*p_base)/(n+k) 收缩小样本桶。
    """
    pairs = sorted(zip([float(v) for v in probs], [float(v) for v in outcomes]))
    if not pairs:
        return []
    base = statistics.fmean(v for _, v in pairs)
    # 相同预测值合并为一个观测块
    merged: List[List[float]] = []  # [x, sum_wy, sum_w]
    for x, y in pairs:
        if merged and merged[-1][0] == x:
            merged[-1][1] += y
            merged[-1][2] += 1
        else:
            merged.append([x, y, 1.0])
    blocks: List[List[float]] = []  # [x_max, sum_wy, sum_w]
    for x, wy, w in merged:
        blocks.append([x, wy, w])
        while len(blocks) >= 2 and blocks[-2][1] / blocks[-2][2] > blocks[-1][1] / blocks[-1][2]:
            b = blocks.pop()
            a = blocks.pop()
            blocks.append([b[0], a[1] + b[1], a[2] + b[2]])
    table = []
    for x, wy, w in blocks:
        raw = wy / w
        shrunk = (w * raw + prior_strength * base) / (w + prior_strength)
        table.append([x, shrunk, w])
    # 逐块收缩因样本量不同可能破坏单调性，对收缩值再做一次加权 PAVA 保证 p 随 x 单调不减
    post: List[List[float]] = []
    for x, p_shrunk, w in table:
        post.append([x, p_shrunk * w, w])
        while len(post) >= 2 and post[-2][1] / post[-2][2] > post[-1][1] / post[-1][2]:
            b = post.pop()
            a = post.pop()
            post.append([b[0], a[1] + b[1], a[2] + b[2]])
    return [{"x": round(x, 6), "p": round(wy / w, 6), "n": int(w)} for x, wy, w in post]


def isotonic_apply(p: float, table: Sequence[Dict[str, float]]) -> float:
    """按校准表线性插值；超出范围取端点，保证不产生越界概率。"""
    if not table:
        return p
    if p <= table[0]["x"]:
        return table[0]["p"]
    if p >= table[-1]["x"]:
        return table[-1]["p"]
    for i in range(1, len(table)):
        if p <= table[i]["x"]:
            x0, y0 = table[i - 1]["x"], table[i - 1]["p"]
            x1, y1 = table[i]["x"], table[i]["p"]
            return y0 + (y1 - y0) * (p - x0) / (x1 - x0) if x1 > x0 else y1
    return table[-1]["p"]


# ---------------------------------------------------------------------------
# 3. 滚动 OOS 与准入护栏（直接编码台账 8.1 / 8.2）
# ---------------------------------------------------------------------------

def walk_forward_splits(dates: Sequence[str], train: int = 90,
                        test: int = 30, step: int = 30) -> List[Dict[str, object]]:
    """生成不重叠验证窗（台账 8.2 第 3 条：90/30/30 的 6 窗覆盖 180 日）。"""
    n = len(dates)
    out = []
    start = train
    i = 0
    while start + test <= n:
        out.append({"fold": i, "train": [dates[start - train], dates[start - 1]],
                    "test": [dates[start], dates[start + test - 1]],
                    "train_days": train, "test_days": test})
        start += step
        i += 1
    return out


@dataclass
class AdmissionInput:
    """一次准入评审的输入；delta_series 为逐日「候选混合 - 当前基线」增量。"""
    days: int
    observations: int
    delta_series: Sequence[float]
    hit_delta: float                 # 候选命中率 - 基线命中率
    brier_delta: float               # 候选 Brier - 基线 Brier（<=0 为不恶化）
    max_weight_change: float         # 单次权重最大相对变动
    nw_lags: int = 5
    cost_bp: float = 20.0            # 往返成本，单位 bp；用于净超额报告


@dataclass
class AdmissionResult:
    passed: bool
    checks: List[Dict[str, object]] = field(default_factory=list)
    diagnostics: Dict[str, float] = field(default_factory=dict)


def admission_gate(inp: AdmissionInput) -> AdmissionResult:
    """台账 8.1 五类硬门槛，缺一不可；额外给出 NW t 与成本后净超额。"""
    d = [float(v) for v in inp.delta_series]
    mean = statistics.fmean(d) if d else 0.0
    t = paired_t(d)
    nwt = newey_west_t(d, inp.nw_lags)
    net_after_cost = mean - inp.cost_bp / 100.0
    checks = [
        {"name": "样本量", "rule": ">=20 交易日 且 >=100 观测",
         "value": f"{inp.days}日/{inp.observations}观测",
         "pass": inp.days >= 20 and inp.observations >= 100},
        {"name": "增量方向", "rule": "同口径下窗口日均超额差 > 0",
         "value": round(mean, 4), "pass": mean > 0},
        {"name": "增量显著性", "rule": "拼接逐日增量序列配对 t >= 3.0",
         "value": round(t, 3), "pass": t >= 3.0},
        {"name": "命中率保护", "rule": "hit_delta >= -0.02",
         "value": round(inp.hit_delta, 4), "pass": inp.hit_delta >= -0.02},
        {"name": "概率与权重护栏", "rule": "brier_delta <= 0 且 max_weight_change <= 0.2",
         "value": f"brier {round(inp.brier_delta,4)} / w {round(inp.max_weight_change,4)}",
         "pass": inp.brier_delta <= 0 and inp.max_weight_change <= 0.2},
    ]
    return AdmissionResult(
        passed=all(c["pass"] for c in checks), checks=checks,
        diagnostics={"mean_delta_pp": round(mean, 4), "paired_t": round(t, 3),
                     "newey_west_t": round(nwt, 3),
                     "net_after_cost_pp": round(net_after_cost, 4),
                     "cost_bp": inp.cost_bp},
    )


def psi(expected: Sequence[float], actual: Sequence[float], bins: int = 10) -> float:
    """群体稳定性指数 PSI：特征/预测分布漂移监控。"""
    if not expected or not actual:
        return 0.0
    lo, hi = min(min(expected), min(actual)), max(max(expected), max(actual))
    if hi <= lo:
        return 0.0
    eps = 1e-6
    def hist(v: Sequence[float]) -> List[float]:
        h = [0.0] * bins
        for x in v:
            h[min(bins - 1, int((x - lo) / (hi - lo) * bins))] += 1
        return [c / len(v) for c in h]
    e, a = hist(expected), hist(actual)
    return round(sum((ai - ei) * math.log((ai + eps) / (ei + eps))
                     for ei, ai in zip(e, a)), 6)


def rank_quality(scores: Sequence[float], outcomes: Sequence[int],
                 groups: int = 5) -> Dict[str, object]:
    """排序质量：RankIC + 分组实际频率单调性（评估相对评分，而非概率数值）。"""
    s = [float(v) for v in scores]
    y = [float(v) for v in outcomes]
    n = len(s)
    if n != len(y) or n < 2:
        return {"rank_ic": 0.0, "groups": [], "monotone": False}
    order = sorted(range(n), key=lambda i: s[i], reverse=True)
    size = n // groups
    buckets = []
    for g in range(groups):
        ids = order[g * size:(g + 1) * size] if g < groups - 1 else order[g * size:]
        buckets.append({"group": g + 1, "n": len(ids),
                        "actual": round(statistics.fmean(y[i] for i in ids), 4) if ids else None})
    vals = [b["actual"] for b in buckets if b["actual"] is not None]
    return {
        "rank_ic": round(spearman(s, y), 4),
        "groups": buckets,
        "monotone": all(vals[i] >= vals[i + 1] - 0.02 for i in range(len(vals) - 1)),
        "top_minus_bottom_pp": round((vals[0] - vals[-1]) * 100, 2) if len(vals) >= 2 else None,
    }


# ---------------------------------------------------------------------------
# 4. 归档快照诊断（只读，纯复算，不生成数据）
# ---------------------------------------------------------------------------

def diagnose_snapshot(base: str) -> Dict[str, object]:
    """用平台归档快照复算校准、验证功效、稳定性与选择偏差。"""
    def L(p: str):
        with open(os.path.join(base, p), encoding="utf-8") as f:
            return json.load(f)

    out: Dict[str, object] = {"snapshot": base}
    bt = L("data/top5_backtest.json")
    picks = [(d["prob"], int(bool(d["up"]))) for day in bt["detail"] for d in day["picks"]]
    probs = [p for p, _ in picks]
    ys = [y for _, y in picks]
    decomp = brier_decomposition(probs, ys)
    lo, hi = wilson_ci(sum(ys), len(ys))
    out["calibration"] = {
        **decomp,
        "hit_rate_ci95": [round(lo, 4), round(hi, 4)],
        "ci_contains_050": lo <= 0.5 <= hi,
        "curve": calibration_curve(probs, ys),
        "calibration_table": isotonic_fit(probs, ys),
        "rank_quality": rank_quality(probs, ys),
    }
    vh = L("data/validation_history.json")["records"]
    ex = [r["excess_return"] for r in vh]
    out["validation_window"] = {
        "days": len(vh), "observations": sum(r["n"] for r in vh),
        "mean_excess_pp": round(statistics.fmean(ex), 3),
        "paired_t": round(paired_t(ex), 3),
        "std_excess_pp": round(statistics.stdev(ex), 3),
        "mean_brier": round(statistics.fmean(r["brier"] for r in vh), 4),
    }
    roll = L("data/top5_roll.json")["series"]
    exr = [x["ex"] for x in roll]
    half = len(exr) // 2
    out["roll_stability"] = {
        "days": len(exr), "mean_excess_pp": round(statistics.fmean(exr), 3),
        "paired_t": round(paired_t(exr), 3),
        "positive_days_ratio": round(sum(1 for v in exr if v > 0) / len(exr), 3),
        "first_half_mean": round(statistics.fmean(exr[:half]), 3),
        "second_half_mean": round(statistics.fmean(exr[half:]), 3),
        "first_half_t": round(paired_t(exr[:half]), 3),
        "second_half_t": round(paired_t(exr[half:]), 3),
        "newey_west_t": round(newey_west_t(exr), 3),
    }
    ao = L("data/auto_optimize.json")["optimize"]
    cands = ao["candidates"]
    tr = [c["train"]["excess"] for c in cands]
    te = [c["test"]["excess"] for c in cands]
    out["optimizer_selection"] = {
        "n_candidates": len(cands), "days": ao["days"], "samples": ao["samples"],
        "split_date": ao["split_date"], "switched": ao["switched"],
        "current_test_excess": ao["current"]["test"]["excess"],
        "best_candidate_test_excess": ao["best_candidate"]["test"]["excess"],
        "reported_gain_pp": round(ao["best_candidate"]["test"]["excess"]
                                  - ao["current"]["test"]["excess"], 3),
        "train_best_is_test_best": int(tr.index(max(tr))) == int(te.index(max(te))),
        "selection_gain_vs_mean_pp": round(max(te) - statistics.fmean(te), 3),
    }
    mc = L("data/model_config.json")
    out["optimizer_progress"] = {
        "version": mc["version"], "status": mc["status"],
        "objective": mc["objective"]["name"], "guard": mc["guard"],
        "days": mc["optimization"]["trading_days"], "need_days": mc["optimization"]["need_days"],
        "observations": mc["optimization"]["observations"],
        "need_obs": mc["optimization"]["need_obs"],
    }
    out["objective_registry"] = {k: v["label"] for k, v in OBJECTIVES.items()}
    return out


# ---------------------------------------------------------------------------
# 5. 自检
# ---------------------------------------------------------------------------

def self_test() -> None:
    probs = [0.6] * 50 + [0.62] * 50
    ys = [1, 0] * 25 + [1, 1, 0, 1] * 12 + [1, 0]
    ys = ys[:100]
    d = brier_decomposition(probs, ys)
    assert abs(d["brier_binned"] - (d["reliability"] - d["resolution"] + d["uncertainty"])) < 1e-5
    tab = isotonic_fit(probs, ys)
    assert all(tab[i]["p"] <= tab[i + 1]["p"] + 1e-9 for i in range(len(tab) - 1))
    # 小样本桶强收缩可能反转单调，二次 PAVA 后仍须单调不减
    p_u = [0.50] * 2 + [0.60] * 50 + [0.90] * 20
    y_u = [0] * 2 + [1] * 20 + [0] * 30 + [1] * 20
    tab_u = isotonic_fit(p_u, y_u, prior_strength=100.0)
    assert all(tab_u[i]["p"] <= tab_u[i + 1]["p"] + 1e-9 for i in range(len(tab_u) - 1)), tab_u
    assert 0 <= isotonic_apply(0.61, tab) <= 1
    lo, hi = wilson_ci(52, 95)
    assert lo < 0.55 < hi
    steady = [1, 1.01, 0.99, 1.02, 0.98]
    assert paired_t(steady) > 3
    assert newey_west_t(steady) > 0
    splits = walk_forward_splits([str(i) for i in range(300)])
    assert len(splits) == 7 and splits[0]["test"][1] != splits[1]["test"][0]
    bad = admission_gate(AdmissionInput(5, 25, [2.15, -4.098, -4.993, -1.766, 4.155],
                                        0.0, -0.001, 0.0))
    assert not bad.passed and not bad.checks[0]["pass"] and not bad.checks[2]["pass"]
    good = admission_gate(AdmissionInput(20, 100,
                                        [0.5 + 0.01 * (i % 3 - 1) for i in range(20)],
                                        0.0, -0.001, 0.1))
    assert good.passed
    assert psi([0.6] * 100, [0.9] * 100) > 0.1
    assert abs(spearman([1, 2, 3], [1, 2, 3]) - 1.0) < 1e-9
    assert TRADABLE_OBJECTIVES == ["next_open_to_close_up"]
    try:
        assert_same_objective("next_open_to_close_up", "promote")
        raise AssertionError("应当拒绝跨口径比较")
    except ValueError:
        pass
    print("self-test OK: 14 组断言全部通过")


def main() -> None:
    ap = argparse.ArgumentParser(description="平台预测治理层（旁路）")
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--diagnose", help="平台 snapshot 目录")
    ap.add_argument("--out", help="诊断 JSON 输出路径")
    a = ap.parse_args()
    if a.self_test:
        self_test()
    if a.diagnose:
        res = diagnose_snapshot(a.diagnose)
        text = json.dumps(res, ensure_ascii=False, indent=2)
        if a.out:
            with open(a.out, "w", encoding="utf-8") as f:
                f.write(text + "\n")
            print("诊断已写入", a.out)
        else:
            print(text)
    if not a.self_test and not a.diagnose:
        ap.print_help()


if __name__ == "__main__":
    main()
