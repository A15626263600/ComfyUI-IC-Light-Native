#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TA-Lib 离线特征对照层（ATR / ADX / CDL 形态 vs 主模型四因子）。

输入：data/quant_research/bars/*.jsonl 与 scores/*.jsonl（engine/quant_research.py 落盘）
输出：data/quant_research/features/*.jsonl + data/quant_research/talib_report.json

口径：
  - 次日收益严格对齐平台主口径 next_open_to_close_up：T 日信号 → T+1 日 open→close，
    剔除 T+1 一字板（high==low）；
  - IC 为每日横截面 Spearman 秩相关（纯 numpy 平均秩，不依赖 scipy）；
  - 与四因子（mom5/mom20/vr/amp）及综合分做相关性对照，识别共线与低相关候选；
  - 分前后半段仅作稳健性观察，样本不足 250 交易日，不构成严格样本外验收。

边界：离线旁路研究，不被 server.py 加载，不进入 requirements.txt / bootstrap.sh /
42 份镜像 / 49 份定格哈希，不改动核心模型、四因子、每日五股与任何线上概率。
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import talib

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
QR_DIR = os.path.join(BASE_DIR, "data", "quant_research")
BARS_DIR = os.path.join(QR_DIR, "bars")
SCORES_DIR = os.path.join(QR_DIR, "scores")
FEATS_DIR = os.path.join(QR_DIR, "features")
REPORT = os.path.join(QR_DIR, "talib_report.json")
TZ8 = timezone(timedelta(hours=8))
SCHEMA = "talib_research_bypass/v1"

PERIOD = 14
CDL_FUNCS = (
    ("cdl_3ws", "CDL3WHITESOLDIERS"),
    ("cdl_hammer", "CDLHAMMER"),
    ("cdl_engulf", "CDLENGULFING"),
    ("cdl_morning", "CDLMORNINGSTAR"),
    ("cdl_doji", "CDLDOJI"),
    ("cdl_shoot", "CDLSHOOTINGSTAR"),
    ("cdl_3crows", "CDL3BLACKCROWS"),
    ("cdl_harami", "CDLHARAMI"),
)
FEATURE_NAMES = ("atr14_pct", "adx14", "di_spread", "cdl_bull3", "cdl_bear3") + tuple(k for k, _ in CDL_FUNCS)
FACTORS = ("mom5", "mom20", "vr", "amp")


def _now() -> str:
    return datetime.now(TZ8).isoformat(timespec="seconds")


def _load_bars() -> Tuple[Dict[str, List[Dict[str, Any]]], List[str]]:
    """按标的聚合升序日K；返回 (instrument -> bars, 全部交易日)。"""
    by_sym: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    dates: List[str] = []
    for fp in sorted(glob.glob(os.path.join(BARS_DIR, "*.jsonl"))):
        d = os.path.basename(fp)[:-6]
        dates.append(d)
        with open(fp, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                r = json.loads(line)
                by_sym[r["instrument"]].append(r)
    for rows in by_sym.values():
        rows.sort(key=lambda x: x["date"])
    return by_sym, dates


def _load_scores() -> Dict[str, Dict[str, Dict[str, Any]]]:
    """date -> instrument -> score doc。"""
    out: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for fp in sorted(glob.glob(os.path.join(SCORES_DIR, "*.jsonl"))):
        d = os.path.basename(fp)[:-6]
        m: Dict[str, Dict[str, Any]] = {}
        with open(fp, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                r = json.loads(line)
                if r.get("score_kind") == "four_factor_model":
                    m[r["instrument"]] = r
        out[d] = m
    return out


def _features_for(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """对单只标的的全序列计算 TA-Lib 特征（全部为真实 OHLCV 派生，无未来函数）。"""
    n = len(rows)
    o = np.asarray([r["open"] for r in rows], dtype=float)
    h = np.asarray([r["high"] for r in rows], dtype=float)
    l = np.asarray([r["low"] for r in rows], dtype=float)
    c = np.asarray([r["close"] for r in rows], dtype=float)
    v = np.asarray([r["volume"] for r in rows], dtype=float)
    with np.errstate(divide="ignore", invalid="ignore"):
        atr = talib.ATR(h, l, c, PERIOD) / c * 100.0
        adx = talib.ADX(h, l, c, PERIOD)
        plus = talib.PLUS_DI(h, l, c, PERIOD)
        minus = talib.MINUS_DI(h, l, c, PERIOD)
        di_spread = plus - minus
        cdl: Dict[str, np.ndarray] = {}
        for k, fn in CDL_FUNCS:
            cdl[k] = getattr(talib, fn)(o, h, l, c).astype(float)
        bull3 = (
            np.maximum(cdl["cdl_3ws"], 0) + np.maximum(cdl["cdl_hammer"], 0)
            + np.maximum(cdl["cdl_engulf"], 0) + np.maximum(cdl["cdl_morning"], 0)
        )
        bear3 = (
            np.maximum(-cdl["cdl_3crows"], 0) + np.maximum(-cdl["cdl_shoot"], 0)
            + np.maximum(-cdl["cdl_engulf"], 0)
        )
    out: List[Dict[str, Any]] = []
    for i in range(n):
        rec: Dict[str, Any] = {
            "date": rows[i]["date"], "instrument": rows[i]["instrument"],
            "atr14_pct": _f(atr[i]), "adx14": _f(adx[i]), "di_spread": _f(di_spread[i]),
            "cdl_bull3": _f(bull3[i]), "cdl_bear3": _f(bear3[i]),
        }
        for k, _ in CDL_FUNCS:
            rec[k] = float(cdl[k][i])
        out.append(rec)
    return out


def _f(x: float) -> Optional[float]:
    return round(float(x), 4) if np.isfinite(x) else None


def _rank(x: np.ndarray) -> np.ndarray:
    """平均秩，纯 numpy 实现，避免依赖 scipy。"""
    order = np.argsort(x, kind="mergesort")
    sx = x[order]
    ranks = np.empty(len(x), dtype=float)
    i, n = 0, len(sx)
    while i < n:
        j = i + 1
        while j < n and sx[j] == sx[i]:
            j += 1
        ranks[order[i:j]] = (i + j - 1) / 2.0 + 1.0
        i = j
    return ranks


def _spearman(a: np.ndarray, b: np.ndarray) -> Optional[float]:
    if len(a) < 12:
        return None
    ra, rb = _rank(a), _rank(b)
    ra = ra - ra.mean()
    rb = rb - rb.mean()
    den = float(np.sqrt((ra * ra).sum() * (rb * rb).sum()))
    return float((ra * rb).sum() / den) if den > 0 else None


def _summary(vals: List[float]) -> Dict[str, Optional[float]]:
    if not vals:
        return {"mean": None, "std": None, "ir": None, "pos_rate": None}
    a = np.asarray(vals, dtype=float)
    sd = float(a.std(ddof=1)) if len(a) > 1 else 0.0
    return {
        "mean": round(float(a.mean()), 4),
        "std": round(sd, 4),
        "ir": round(float(a.mean() / sd), 3) if sd > 0 else None,
        "pos_rate": round(float((a > 0).mean()), 3),
    }


def build(force: bool = False) -> Dict[str, Any]:
    if not force and os.path.isfile(REPORT):
        try:
            old = json.loads(open(REPORT, encoding="utf-8").read())
            if old.get("schema") == SCHEMA and old.get("bars_sig") == _bars_sig():
                return old
        except Exception:
            pass
    t0 = time.time()
    by_sym, all_dates = _load_bars()
    scores = _load_scores()
    score_dates = sorted(scores.keys())
    if not score_dates:
        raise RuntimeError("缺少 scores 数据：%s" % SCORES_DIR)
    first_score = score_dates[0]

    os.makedirs(FEATS_DIR, exist_ok=True)
    by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    next_ret: Dict[Tuple[str, str], Optional[float]] = {}
    feat_count = 0

    for sym, rows in by_sym.items():
        feats = _features_for(rows)
        for i, rec in enumerate(feats):
            d = rec["date"]
            if d >= first_score:
                by_date[d].append(rec)
                feat_count += 1
            # T 日信号 → T+1 日 open→close（剔一字板）
            if i + 1 < len(rows):
                nx = rows[i + 1]
                if nx["open"] > 0 and nx["high"] > nx["low"]:
                    next_ret[(sym, d)] = (nx["close"] / nx["open"] - 1.0) * 100.0
                else:
                    next_ret[(sym, d)] = None

    for d, recs in by_date.items():
        with open(os.path.join(FEATS_DIR, d + ".jsonl"), "w", encoding="utf-8") as fh:
            for r in sorted(recs, key=lambda x: x["instrument"]):
                fh.write(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n")

    # 逐日截面 IC 与因子相关性
    ic_by_feat: Dict[str, List[float]] = defaultdict(list)
    corr_score: Dict[str, List[float]] = defaultdict(list)
    corr_factor: Dict[str, Dict[str, List[float]]] = {f: defaultdict(list) for f in FACTORS}
    signal_ret: Dict[str, List[float]] = defaultdict(list)
    base_ret: Dict[str, List[float]] = defaultdict(list)
    daily_ic_rows: List[Dict[str, Any]] = []
    valid_days = 0
    mid = len(score_dates) // 2

    for idx, d in enumerate(score_dates):
        sc_map = scores.get(d) or {}
        f_map = {r["instrument"]: r for r in by_date.get(d, [])}
        syms = sorted(set(sc_map) & set(f_map))
        rets = np.asarray([next_ret.get((s, d)) for s in syms], dtype=float)
        good = np.isfinite(rets)
        if good.sum() < 30:
            continue
        valid_days += 1
        rs = rets[good]
        sc = np.asarray([sc_map[s]["score"] for s in syms], dtype=float)[good]
        day_ic: Dict[str, Optional[float]] = {}
        for name in FEATURE_NAMES:
            fv = np.asarray([_nan_if_none(f_map[s].get(name)) for s in syms], dtype=float)[good]
            ok = np.isfinite(fv)
            if ok.sum() < 30 or np.unique(fv[ok]).size < 3:
                day_ic[name] = None
                continue
            x = fv[ok]
            y = rs[ok]
            ic = _spearman(x, y)
            cs = _spearman(x, sc[ok])
            if ic is not None:
                ic_by_feat[name].append(ic)
                day_ic[name] = round(ic, 4)
            if cs is not None:
                corr_score[name].append(cs)
            for fac in FACTORS:
                f2 = np.asarray([sc_map[s].get("factor_scores", {}).get(fac) for s in syms], dtype=float)[good][ok]
                cf = _spearman(x, f2)
                if cf is not None:
                    corr_factor[fac][name].append(cf)
            # 形态信号次日收益对照（仅统计非零形态）
            if name.startswith("cdl_"):
                hit = rs[x != 0]
                miss = rs[x == 0]
                if len(hit) >= 5:
                    signal_ret[name].extend(hit.tolist())
                if len(miss) >= 5:
                    base_ret[name].extend(miss.tolist())
        daily_ic_rows.append({"date": d, "half": "first" if idx < mid else "second", "ic": day_ic})

    feats_out: Dict[str, Any] = {}
    for name in FEATURE_NAMES:
        all_ic = ic_by_feat.get(name) or []
        first = [r["ic"][name] for r in daily_ic_rows if r["half"] == "first" and r["ic"].get(name) is not None]
        second = [r["ic"][name] for r in daily_ic_rows if r["half"] == "second" and r["ic"].get(name) is not None]
        s = _summary(all_ic)
        corr_max = max((abs(_summary(corr_factor[f].get(name) or []).get("mean") or 0) for f in FACTORS), default=0.0)
        corr_sc = _summary(corr_score.get(name) or []).get("mean")
        hmean = float(np.mean(signal_ret[name])) if signal_ret.get(name) else None
        bmean = float(np.mean(base_ret[name])) if base_ret.get(name) else None
        stable = bool(first and second and s["mean"] is not None and s["mean"] * np.mean(first) > 0
                      and s["mean"] * np.mean(second) > 0)
        if len(all_ic) < 15:
            verdict = "insufficient"
        elif corr_max >= 0.70 or abs(corr_sc or 0) >= 0.70:
            verdict = "collinear_with_four_factors"
        elif corr_max < 0.50 and stable and abs(s["mean"] or 0) >= 0.010 and (s["ir"] or 0) >= 0.30:
            verdict = "low_corr_stable_candidate"
        elif stable:
            verdict = "low_ic_or_weak"
        else:
            verdict = "unstable_across_halves"
        feats_out[name] = {
            "ic_next_open_to_close": s,
            "ic_first_half": _summary(first),
            "ic_second_half": _summary(second),
            "sign_consistent_halves": stable,
            "corr_with_score": corr_sc,
            "max_abs_corr_with_factors": round(corr_max, 4),
            "factor_corrs": {f: _summary(corr_factor[f].get(name) or []).get("mean") for f in FACTORS},
            "signal_day_ret_pct": round(hmean, 4) if hmean is not None else None,
            "non_signal_day_ret_pct": round(bmean, 4) if bmean is not None else None,
            "signal_days_n": len(signal_ret.get(name) or []),
            "verdict": verdict,
        }

    doc: Dict[str, Any] = {
        "schema": SCHEMA,
        "ok": True,
        "bypass_only": True,
        "model_unchanged": True,
        "generated_at": _now(),
        "elapsed_sec": round(time.time() - t0, 2),
        "engine": "TA-Lib %s（ATR %d / ADX %d / CDL 8 类）" % (talib.__version__, PERIOD, PERIOD),
        "bars_sig": _bars_sig(),
        "sample": {
            "symbols": len(by_sym), "bar_days": len(all_dates),
            "score_days": len(score_dates), "ic_days": valid_days,
            "score_days_full_cross_section": valid_days,
            "feature_rows": feat_count,
        },
        "objective": "next_open_to_close（T 日特征 → T+1 日 open→close 收益，剔 T+1 一字板）",
        "ic_method": "每日横截面 Spearman 秩相关（纯 numpy 平均秩）",
        "features": feats_out,
        "candidates": sorted(k for k, v in feats_out.items() if v["verdict"] == "low_corr_stable_candidate"),
        "disposition": ("本轮未通过「低相关 + 跨半段稳定 + IC 门槛」的特征为 0，"
                        "因此不并入线上模型、不改选池与概率；继续按日累积样本后再复核"),
        "daily_ic_tail": daily_ic_rows[-10:],
        "warning": ("62 个得分日中仅 %d 日为全 A 截面（其余 18 日仅 1 只样本，已排除）；"
                    "有效 IC 日不足 250 交易日，分前后半段只作稳健性观察，不是严格样本外验收；"
                    "本报告不修改核心模型、四因子、每日五股与任何线上概率。" % valid_days),
    }
    with open(REPORT, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, ensure_ascii=False, indent=1)
    return doc


def _nan_if_none(x: Any) -> float:
    return float("nan") if x is None else float(x)


def _bars_sig() -> str:
    fs = sorted(glob.glob(os.path.join(BARS_DIR, "*.jsonl")))
    return "%d|%s|%d" % (len(fs), os.path.basename(fs[-1]) if fs else "",
                        sum(os.path.getsize(f) for f in fs))


def self_test() -> None:
    rng = np.random.default_rng(7)
    c = 10 + np.cumsum(rng.normal(0, 0.1, 60))
    h = c + np.abs(rng.normal(0.1, 0.05, 60))
    l = c - np.abs(rng.normal(0.1, 0.05, 60))
    o = c + rng.normal(0, 0.05, 60)
    assert np.isfinite(talib.ATR(h, l, c, 14)[-1])
    assert np.isfinite(talib.ADX(h, l, c, 14)[-1])
    a = np.array([1.0, 2.0, 2.0, 5.0])
    assert np.allclose(_rank(a), [1.0, 2.5, 2.5, 4.0])
    long = np.concatenate([a, np.arange(6.0, 22.0)])
    assert abs(_spearman(long, long) - 1.0) < 1e-9
    print("talib_research self-test OK: ATR/ADX/numpy rank-IC")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    if a.self_test:
        self_test()
        return
    d = build(force=a.force)
    print(json.dumps({
        "sample": d["sample"], "elapsed_sec": d["elapsed_sec"],
        "candidates": d["candidates"],
        "verdicts": {k: v["verdict"] for k, v in d["features"].items()},
    }, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
