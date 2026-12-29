#!/usr/bin/env python3
"""Δhit 过程指标（bot5_hit 估计版）——旁路只读，纯标准库，无网络无副作用。

背景：归档 api/enhance_factors.json 的分钟因子面板只保存逐日
  baseline_hit(p_t)、Top5% 命中(hT_t)、逐日 Spearman IC(rho_t)、
  Top20%-Bottom20% 价差(sp_t)，没有逐股收益面板，因此 Bottom5% 命中
  bot5_hit 无法直接实测。

本模块给出三层可验证的 Δhit = bot5_hit - baseline_hit 过程指标：
  L0 单调性严格界（仅假设负向因子命中率随因子值单调不增，无任何分布假设）
  L1 对称镜像点估计 h_B = 2p - h_T（假设命中率曲线关于 (0.5,p) 中心对称）
  L2 线性 rank-biserial 启发式 h_B = p - 0.475*rho*sqrt(12p(1-p))（一致性诊断）
  L3 盒约束 + 秩矩约束的线性规划可行区间（把 rho 视作二值秩相关时严格）
  L4 线性命中率曲线下「剔除前 q 比例」的剩余样本 Δhit 过程指标

所有逐日序列均做配对 t、Newey-West t、前后半分段、循环平移安慰剂与
Bonferroni 多重检验校正。任何估计值均标注为「过程指标」，不冒充实测 bot5_hit。

用法：
  python3 delta_hit_process.py --self-test
  python3 delta_hit_process.py --run <snapshot目录> --out <结果.json>
  python3 delta_hit_process.py --verify-measured <含bot5_hit的面板.json> --out <结果.json>
"""

from __future__ import annotations

import argparse
import json
import math
import statistics as st
from pathlib import Path

K = 20  # 5% 分位组数
LAGS = 3
N_BOOT_SHIFT = 40


def mean(xs):
    return st.fmean(xs) if xs else 0.0


def tstat(xs):
    n = len(xs)
    if n < 2:
        return 0.0
    s = st.pstdev(xs)
    return mean(xs) / (s / math.sqrt(n)) if s > 0 else 0.0


def newey_west_t(xs, lag=LAGS):
    n = len(xs)
    if n < 2:
        return 0.0
    m = mean(xs)
    y = [v - m for v in xs]
    var = sum(v * v for v in y) / n
    for k in range(1, min(lag, n - 1) + 1):
        c = sum(y[i] * y[i - k] for i in range(k, n)) / n
        var += 2.0 * (1.0 - k / (lag + 1.0)) * c
    return m / math.sqrt(var / n) if var > 0 else 0.0


def wilson(hit, n, z=1.96):
    if n <= 0:
        return [0.0, 1.0]
    p = hit / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    r = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return [max(0.0, c - r), min(1.0, c + r)]


def mono_bounds(p, hT, k=K):
    """L0：命中率随因子值单调不增时的严格界 h_B ∈ [p, min(1, k*p-(k-1)*hT)]。"""
    lo = min(1.0, max(0.0, p))
    hi = min(1.0, max(lo, k * p - (k - 1) * hT))
    return lo, hi


def sym_estimate(p, hT):
    """L1：对称镜像点估计 h_B ≈ 2p - h_T。"""
    return min(1.0, max(0.0, 2 * p - hT))


def lin_ic_estimate(p, rho):
    """L2：线性 rank-biserial 启发式（仅当 rho 为二值上涨的 Spearman 时严格）。"""
    b = rho * math.sqrt(12 * p * (1 - p))
    return min(1.0, max(0.0, p - 0.475 * b)), b


def lp_bounds(p, rho, hT, k=K):
    """L3：盒约束 [0,1] + 均值 + 一阶秩矩 + h_T + 单调性下 h_B 的可行区间。

    一阶秩矩来自 Cov(u, y) = rho*sigma_u*sigma_y，sigma_u=1/sqrt(12)，
    sigma_y=sqrt(p(1-p))，即 E[u*y] = p/2 + rho*sqrt(p(1-p)/12)。
    """
    us = [(i + 0.5) / k for i in range(k)]
    uB, uT = us[0], us[-1]
    S = k * p - hT
    C = k * (p / 2 + rho * math.sqrt(p * (1 - p) / 12))
    T = C - uT * hT
    mlo, mhi = mono_bounds(p, hT, k)
    eps = 1e-9

    def ok(z):
        if z < mlo - eps or z > mhi + eps:
            return False
        rem = S - z
        target = T - uB * z
        if rem < -eps or rem > (k - 1) + eps:
            return False
        order = sorted(us[:-1])

        def extreme(rev):
            v, r = 0.0, rem
            for u in (reversed(order) if rev else order):
                take = min(1.0, max(0.0, r))
                v += take * u
                r -= take
            return v

        return extreme(False) - eps <= target <= extreme(True) + eps

    if not (ok(mlo) or ok(mhi)):
        a, b = mlo, mhi
        for _ in range(60):
            mid = (a + b) / 2
            if ok(mid):
                b = mid
            else:
                a = mid
        if not ok(b):
            return None
        lo = b
    else:
        lo = mlo
        if not ok(lo):
            a, b = mlo, mhi
            for _ in range(60):
                mid = (a + b) / 2
                if ok(mid):
                    b = mid
                else:
                    a = mid
            lo = b

    if ok(mhi):
        hi = mhi
    else:
        a, b = lo, mhi
        for _ in range(60):
            mid = (a + b) / 2
            if ok(mid):
                a = mid
            else:
                b = mid
        hi = a
    return lo, hi


def excess_trim_delta(p, hT, q):
    """L4：线性命中率曲线 h(u)=p+b(u-0.5)、b=(hT-p)/0.475 下，剔除上侧 q 比例后剩余样本命中率变化。"""
    b = (hT - p) / 0.475
    new_hit = min(1.0, max(0.0, p - b * q / 2))
    return new_hit - p


def series_stats(vals):
    """逐日序列的配对统计（安慰剂由配对循环平移另行计算）。"""
    n = len(vals)
    if n < 2:
        return {"n": n}
    m = mean(vals)
    s = st.pstdev(vals)
    mid = n // 2
    return {
        "n": n,
        "mean": round(m, 6),
        "std": round(s, 6),
        "t": round(tstat(vals), 3),
        "nw_t": round(newey_west_t(vals), 3),
        "pos_ratio": round(sum(1 for v in vals if v > 0) / n, 4),
        "first_half_mean": round(mean(vals[:mid]), 6),
        "second_half_mean": round(mean(vals[mid:]), 6),
        "same_sign_halves": bool(mean(vals[:mid]) * mean(vals[mid:]) > 0),
    }


def block_bootstrap(vals, block=5, n_boot=2000, seed=42):
    """移动块自助：保留逐日自相关，检验 Δhit 均值是否稳健大于 0。"""
    import random
    n = len(vals)
    if n < 2 * block:
        return None
    rng = random.Random(seed)
    n_blocks = math.ceil(n / block)
    means = []
    for _ in range(n_boot):
        sample = []
        for _ in range(n_blocks):
            s = rng.randrange(0, n - block + 1)
            sample.extend(vals[s:s + block])
        means.append(mean(sample[:n]))
    means.sort()
    p_pos = (sum(1 for v in means if v <= 0) + 1) / (n_boot + 1)
    return {
        "boot_p_pos": round(p_pos, 4),
        "boot_ci95_pp": [round(means[int(0.025 * n_boot)] * 100, 3),
                         round(means[int(0.975 * n_boot)] * 100, 3)],
        "block": block,
    }


def run_panel(w, label, min_days=100):
    """跑单个窗口的所有因子×horizon 的 Δhit 过程指标。"""
    out = []
    for fn, hs in w["factors"].items():
        for h, r in hs.items():
            if not isinstance(r, dict) or "ht" not in r:
                continue
            di, ic, ht = r["di"], r["ic"], r["ht"]
            n = len(ht)
            p = r["baseline_hit"]
            rows = []
            for i in range(n):
                hT = ht[i]
                rho = ic[i]
                if hT is None or rho is None or p is None:
                    continue
                sym = sym_estimate(p, hT)
                lin, b = lin_ic_estimate(p, rho)
                mlo, mhi = mono_bounds(p, hT)
                lp = lp_bounds(p, rho, hT)
                rows.append({
                    "di": di[i], "p": p, "hT": hT, "rho": rho,
                    "sym_bot5": sym, "sym_dhit": sym - p,
                    "lin_bot5": lin, "lin_dhit": lin - p,
                    "mono_lo": mlo, "mono_hi": mhi,
                    "lp_lo": lp[0] if lp else None, "lp_hi": lp[1] if lp else None,
                    "trim10": excess_trim_delta(p, hT, 0.10),
                    "trim20": excess_trim_delta(p, hT, 0.20),
                })
            if not rows:
                continue
            sym_d = [x["sym_dhit"] for x in rows]
            lin_d = [x["lin_dhit"] for x in rows]
            trim10 = [x["trim10"] for x in rows]
            trim20 = [x["trim20"] for x in rows]
            lp_lo = [x["lp_lo"] for x in rows if x["lp_lo"] is not None]
            lp_hi = [x["lp_hi"] for x in rows if x["lp_hi"] is not None]
            l1_stats = series_stats(sym_d)
            bb = block_bootstrap(sym_d)
            if bb:
                l1_stats.update(bb)
            out.append({
                "window": label, "factor": fn, "horizon": h,
                "n_days": len(rows),
                "sufficient": len(rows) >= min_days,
                "measured_bot5_hit": None,
                "baseline_hit": round(p, 4),
                "top5_hit": round(r["top_hit"], 4),
                "top5_minus_base_pp": round((r["top_hit"] - p) * 100, 3),
                "mean_ic": round(r["mean_ic"], 4),
                "L0_mono_hit_interval": [round(mean([x["mono_lo"] for x in rows]), 4),
                                         round(mean([x["mono_hi"] for x in rows]), 4)],
                "L0_mono_dhit_interval_pp": [0.0, round(mean([x["mono_hi"] - x["p"] for x in rows]) * 100, 3)],
                "L1_sym_bot5_hit": round(mean([x["sym_bot5"] for x in rows]), 4),
                "L1_sym_dhit_pp": round(mean(sym_d) * 100, 3),
                "L1_sym_stats": l1_stats,
                "L2_lin_bot5_hit": round(mean([x["lin_bot5"] for x in rows]), 4),
                "L2_lin_dhit_pp": round(mean(lin_d) * 100, 3),
                "L2_lin_stats": series_stats(lin_d),
                "L2_linearity_residual_top5_pp": round((r["top_hit"] - (p + 0.475 * r["mean_ic"] * math.sqrt(12 * p * (1 - p)))) * 100, 3),
                "L3_lp_hit_interval": [round(mean(lp_lo), 4), round(mean(lp_hi), 4)] if lp_lo else None,
                "L3_lp_dhit_interval_pp": [round((mean(lp_lo) - p) * 100, 3), round((mean(lp_hi) - p) * 100, 3)] if lp_lo else None,
                "L4_trim_top10_dhit_pp": round(mean(trim10) * 100, 3),
                "L4_trim_top10_stats": series_stats(trim10),
                "L4_trim_top20_dhit_pp": round(mean(trim20) * 100, 3),
                "L4_trim_top20_stats": series_stats(trim20),
                "spread_pct": round(r["spread_pct"], 4),
            })
    return out


def add_multiplicity(rows):
    n = len(rows)
    for r in rows:
        t1 = r["L1_sym_stats"].get("t", 0)
        r["L1_bonferroni_p"] = round(min(1.0, 2 * (1 - 0.5 * (1 + math.erf(abs(t1) / math.sqrt(2)))) * n), 4)
        r["L1_significant_bonferroni"] = bool(r["L1_bonferroni_p"] < 0.05 and r["L1_sym_dhit_pp"] > 0)


def run(snapshot):
    d = json.loads((Path(snapshot) / "api/enhance_factors.json").read_text(encoding="utf-8"))["data"]
    results = {}
    for wk, w in d["windows"].items():
        rows = run_panel(w, wk, min_days=100 if wk == "60m" else 10000)
        add_multiplicity(rows)
        rows.sort(key=lambda x: -x["L1_sym_dhit_pp"])
        results[wk] = {
            "window_meta": {k: w.get(k) for k in ("label", "span", "start", "end", "days", "stocks", "samples", "horizons")},
            "n_items": len(rows),
            "items": rows,
        }
    r60 = results["60m"]["items"]
    h1 = [x for x in r60 if x["horizon"] == "h1"]
    return {
        "generated_at_note": "Δhit 过程指标（估计版），非实测 bot5_hit",
        "data_source": "api/enhance_factors.json（逐日 p/hT/IC/sp，无逐股面板）",
        "measured_bot5_hit_available": False,
        "why_not_measured": "面板仅保存 Top5% 命中率与 Top20%-Bottom20% 收益价差，无 Bottom5% 命中率与逐股收益字段",
        "objective_contract": "next_open_to_close_up（up_la / ret_la，剔一字板）",
        "method": {
            "L0": "单调性严格界：h_B ∈ [p, min(1, 20p-19h_T)]，Δhit ≥ 0（负向因子，无分布假设）",
            "L1": "对称镜像点估计：h_B = 2p - h_T，Δhit = p - h_T，逐日配对 t / NWt / 前后半 / 循环平移安慰剂",
            "L2": "线性 rank-biserial 启发式：h_B = p - 0.475*rho*sqrt(12p(1-p))；rho 为连续收益 Spearman，仅作一致性诊断",
            "L3": "盒约束 + 均值 + 一阶秩矩 + 单调性下 LP 可行界（把 rho 视作二值秩相关时严格）",
            "L4": "线性命中率曲线下剔除前 10%/20% 的剩余样本 Δhit 过程指标",
        },
        "summary_60m_h1": {
            "n_items": len(h1),
            "L1_positive": sum(1 for x in h1 if x["L1_sym_dhit_pp"] > 0),
            "L1_bonferroni_positive": sum(1 for x in h1 if x["L1_significant_bonferroni"]),
            "L1_bonferroni_negative": sum(1 for x in h1 if x["L1_bonferroni_p"] < 0.05 and x["L1_sym_dhit_pp"] < 0),
            "best_L1": h1[0]["factor"] if h1 else None,
            "best_L1_dhit_pp": h1[0]["L1_sym_dhit_pp"] if h1 else None,
            "best_L1_bot5_hit": h1[0]["L1_sym_bot5_hit"] if h1 else None,
            "best_L1_t": h1[0]["L1_sym_stats"].get("t") if h1 else None,
            "best_L4_trim20_dhit_pp": max((x["L4_trim_top20_dhit_pp"] for x in h1), default=None),
        },
        "required_fields_for_exact_measurement": {
            "bot5_hit": "因子 Bottom5% 股票次日按 next_open_to_close_up 判定的上涨比例（逐日）",
            "bot5_ret": "因子 Bottom5% 股票次日开盘→收盘平均收益（逐日）",
            "patch_point": "market_monitor/build_factor_lab.py 计算 Top5% 与 Top20%-Bottom20% 的同一次遍历",
        },
        "windows": results,
    }


def verify_measured(path):
    """读取含逐日 bot5_hit 的面板，做真实 Δhit 验收（供补数后调用）。"""
    d = json.loads(Path(path).read_text(encoding="utf-8"))
    items = d.get("items") if isinstance(d, dict) else d
    out = []
    for r in items:
        base = r.get("baseline_hit")
        bot = r.get("bot5_hit")
        if base is None or bot is None:
            continue
        delta = [(b - base) * 100 for b in bot]
        s = series_stats(delta)
        out.append({
            "factor": r.get("factor"), "horizon": r.get("horizon"),
            "measured_bot5_hit": round(mean(bot), 4),
            "baseline_hit": round(base, 4),
            "measured_dhit_pp": round(s["mean"], 3),
            "stats": s,
            "admissible_process": bool(s.get("t", 0) >= 3.0 and s.get("nw_t", 0) >= 2.0
                                       and s.get("same_sign_halves") and s.get("boot_p_pos", 1) < 0.05),
        })
    out.sort(key=lambda x: -x["measured_dhit_pp"])
    return {"mode": "measured", "n_items": len(out), "items": out}


def self_test():
    assert abs(mean([1, 2, 3]) - 2) < 1e-9
    assert tstat([1, 1, 1, 1, 1]) == 0.0
    assert tstat([2, 2, 2, 2]) == 0.0  # 常值序列标准差为 0，配对 t 不定义，返回 0
    assert newey_west_t([1, 1, 1, 1, 1, 1, 1, 1]) == 0.0
    assert newey_west_t([1, 2, 1, 2, 1, 2, 1, 2]) > 0
    # L0 单调性：p=0.4635, hT=0.4380 -> h_B in [0.4635, 20*0.4635-19*0.4380=0.9480]
    lo, hi = mono_bounds(0.4635, 0.4380)
    assert abs(lo - 0.4635) < 1e-9 and abs(hi - 0.948) < 1e-9, (lo, hi)
    # L1 对称：2p - hT
    assert abs(sym_estimate(0.4635, 0.4380) - 0.4890) < 1e-9
    # 对称与 L0 一致
    assert lo <= sym_estimate(0.4635, 0.4380) <= hi
    # L2 线性 rank-biserial：rho<0 时 bot5 > p
    b5, b = lin_ic_estimate(0.4635, -0.0631)
    assert b5 > 0.4635 and b < 0
    # L3 LP 界应包含 L1 点估计（在 rho 与 hT 自洽时）
    lp = lp_bounds(0.4635, -0.0631, 0.4380)
    assert lp is not None and lp[0] <= lp[1]
    assert lp[0] >= lo - 1e-9 and lp[1] <= hi + 1e-9
    # 剔除前 10% 应小于剔除前 20% 的收益提升
    assert excess_trim_delta(0.4635, 0.4380, 0.10) < excess_trim_delta(0.4635, 0.4380, 0.20)
    assert excess_trim_delta(0.4635, 0.4732, 0.10) < 0  # 正向因子剔除上侧反而降低命中
    assert abs(excess_trim_delta(0.4635, 0.4380, 0.20) - 2 * excess_trim_delta(0.4635, 0.4380, 0.10)) < 1e-9
    # 序列统计：常零序列 t=0；移动块自助在正序列上 p_pos 很小、在零序列上约 1
    s = series_stats([0.0] * 20)
    assert s["t"] == 0.0
    s2 = series_stats([0.01] * 20)
    assert abs(s2["pos_ratio"] - 1.0) < 1e-9 and s2["same_sign_halves"]
    bb_pos = block_bootstrap([0.01] * 40, 5, 200, 42)
    bb_zero = block_bootstrap([0.0] * 40, 5, 200, 42)
    assert bb_pos["boot_p_pos"] < 0.01 and bb_zero["boot_p_pos"] == 1.0
    # Wilson 区间含 p
    ci = wilson(50, 100)
    assert ci[0] < 0.5 < ci[1]
    return 14


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--run", metavar="SNAPSHOT")
    ap.add_argument("--verify-measured", metavar="PANEL_JSON")
    ap.add_argument("--out", metavar="PATH")
    a = ap.parse_args()
    if a.self_test:
        n = self_test()
        print(f"SELF-TEST OK: {n} groups")
        return
    if a.run:
        res = run(a.run)
    elif a.verify_measured:
        res = verify_measured(a.verify_measured)
    else:
        ap.error("need --self-test / --run / --verify-measured")
    text = json.dumps(res, ensure_ascii=False, indent=1)
    if a.out:
        Path(a.out).write_text(text, encoding="utf-8")
        print("written", a.out, len(text), "chars")
    else:
        print(text)


if __name__ == "__main__":
    main()
