# -*- coding: utf-8 -*-
"""离线量化研究数据落盘器（不参与线上实时链路）。

边界（不可突破）：
  - 只读线上已有真实数据：snapshot/cache/ref_kline_cache.json、
    data/ai_forecast.json、data/ai_forecast/*.json、data/alpha_signals.json；
  - 仅写 data/quant_research/（已加入 .gitignore，不入库、不进 42/42 镜像），
    绝不修改任何线上 data/*.json、核心模型、四因子定义、每日五股与 49 份定格哈希；
  - 不被 server.py import，不进 bootstrap.sh 强制预装，不新增第三方依赖；
  - 所有分数仅来自真实字段，不臆造；06 当日影子层 score / prob 留空，不写入分数表。

用途：为后续 qlib（TopK / 分组 / 滚动前推 / 成本后收益）与 rqalpha（T+1、
涨跌停撮合、印花税、滑点）离线验证攒齐 (date, instrument) 标准数据。
"""
from __future__ import annotations

import datetime as dt
import glob
import json
import os
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

import engine.atomic_io as atomic_io
from engine import ref_kline

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CACHE_PATH = os.path.join(BASE_DIR, "snapshot", "cache", "ref_kline_cache.json")
OUT_DIR = os.path.join(BASE_DIR, "data", "quant_research")
TZ8 = dt.timezone(dt.timedelta(hours=8))


def _read_json(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _write_jsonl(path: str, rows: List[Dict[str, Any]]) -> None:
    """原子写按日期分文件的 JSONL（同日重跑幂等覆盖，历史日期文件保留）。"""
    body = "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows)
    atomic_io.atomic_write(path, body.encode("utf-8"))


def _iso() -> str:
    return dt.datetime.now(TZ8).isoformat(timespec="seconds")


def _cache_dates(cache: Dict[str, Any]) -> List[str]:
    syms = cache.get("symbols") or {}
    dates: set = set()
    for ent in syms.values():
        if isinstance(ent, dict):
            for b in (ent.get("b") or []):
                if isinstance(b, list) and len(b) >= 6 and len(str(b[0])) == 10:
                    dates.add(str(b[0]))
    return sorted(dates)


def export_bars(cache: Dict[str, Any], out_dir: str, dates: List[str]) -> Dict[str, Any]:
    """导出全市场日 K 到 bars/YYYY-MM-DD.jsonl（腾讯原始日线，不复权）。"""
    bar_dir = os.path.join(out_dir, "bars")
    os.makedirs(bar_dir, exist_ok=True)
    buckets: Dict[str, List[Dict[str, Any]]] = {d: [] for d in dates}
    date_set = set(dates)
    for sym, ent in (cache.get("symbols") or {}).items():
        if not isinstance(ent, dict):
            continue
        for b in (ent.get("b") or []):
            if not isinstance(b, list) or len(b) < 6:
                continue
            d = str(b[0])
            if d not in date_set:
                continue
            try:
                o, c, h, l, v = float(b[1]), float(b[2]), float(b[3]), float(b[4]), float(b[5])
            except (TypeError, ValueError):
                continue
            if c <= 0 or v <= 0:
                continue
            buckets[d].append({
                "date": d, "instrument": sym,
                "open": round(o, 4), "high": round(h, 4),
                "low": round(l, 4), "close": round(c, 4),
                "volume": round(v, 2),
            })
    total = 0
    for d in dates:
        rows = buckets[d]
        if rows:
            _write_jsonl(os.path.join(bar_dir, d + ".jsonl"), rows)
            total += len(rows)
    return {"days": sum(1 for d in dates if buckets[d]), "rows": total}


def export_scores(cache: Dict[str, Any], out_dir: str, dates: List[str]) -> Dict[str, Any]:
    """导出主模型四因子分位与综合分（真实公式，非臆造）到 scores/YYYY-MM-DD.jsonl。"""
    score_dir = os.path.join(out_dir, "scores")
    os.makedirs(score_dir, exist_ok=True)
    total, days = 0, 0
    for bd in dates:
        # factors_at 需要至少 26 根历史，前 25 个交易日不足则跳过
        us = ref_kline.universe_scores(bd)
        if not us:
            continue
        rows = []
        for sym, f in sorted(us.items()):
            rows.append({
                "date": bd, "instrument": sym,
                "score": f.get("score"),
                "score_raw": f.get("score_raw"),
                "factor_scores": f.get("factor_scores"),
                "genes": {k: f.get(k) for k in ("mom5", "mom20", "vr", "amp", "vola",
                                                "pos20", "turnover", "nmc", "ret3", "vol_trend")},
                "score_kind": "four_factor_model",
            })
        _write_jsonl(os.path.join(score_dir, bd + ".jsonl"), rows)
        total += len(rows)
        days += 1
    return {"days": days, "rows": total}


def export_forecasts(out_dir: str) -> Dict[str, Any]:
    """导出真实存在的 AI 置信度 / 12-24 定格条件概率，语义分列不混用。"""
    fc_dir = os.path.join(out_dir, "forecasts")
    os.makedirs(fc_dir, exist_ok=True)
    buckets: Dict[str, List[Dict[str, Any]]] = {}
    sources: List[str] = []

    def add(date: str, code: str, val: Any, kind: str, src: str) -> None:
        try:
            x = float(val)
        except (TypeError, ValueError):
            return
        c = str(code or "").replace("sh", "").replace("sz", "").replace("bj", "")
        if len(c) != 6 or not c.isdigit() or x <= 0:
            return
        buckets.setdefault(date, []).append({
            "date": date, "instrument": c, "score": round(x, 4),
            "score_kind": kind, "source": src,
        })

    paths = [os.path.join(BASE_DIR, "data", "ai_forecast.json")]
    paths += sorted(glob.glob(os.path.join(BASE_DIR, "data", "ai_forecast", "*.json")))
    for p in paths:
        d = _read_json(p)
        if not d:
            continue
        day = str(d.get("date") or "").replace("-", "")
        if len(day) != 8:
            continue
        sources.append(os.path.relpath(p, BASE_DIR))
        for it in (d.get("items") or d.get("candidates") or []):
            if isinstance(it, dict):
                add(day, it.get("code"), it.get("confidence"), "ai_forecast_confidence",
                    os.path.basename(p))
    frozen = os.path.join(BASE_DIR, "data", "alpha_signals.json")
    fd = _read_json(frozen)
    if fd and str(fd.get("date") or "") == "20261224":
        sources.append("data/alpha_signals.json")
        for key in ("holds", "watch"):
            for it in (fd.get(key) or []):
                if isinstance(it, dict):
                    add("20261224", it.get("code"), it.get("prob"), "frozen_prob",
                        "alpha_signals.json")
    total = 0
    for day, rows in buckets.items():
        _write_jsonl(os.path.join(fc_dir, day + ".jsonl"), rows)
        total += len(rows)
    return {"days": len(buckets), "rows": total, "sources": sources}


def run() -> Dict[str, Any]:
    """执行一次离线落盘：只读现有缓存与预测文件，绝不触碰线上运行态。"""
    t0 = time.time()
    cache = _read_json(CACHE_PATH)
    if not cache or not isinstance(cache.get("symbols"), dict):
        raise RuntimeError("ref_kline cache unavailable: " + CACHE_PATH)
    dates = _cache_dates(cache)
    os.makedirs(OUT_DIR, exist_ok=True)
    bars = export_bars(cache, OUT_DIR, dates)
    scores = export_scores(cache, OUT_DIR, dates)
    forecasts = export_forecasts(OUT_DIR)
    status = {
        "ok": True,
        "generated_at": _iso(),
        "elapsed_sec": round(time.time() - t0, 2),
        "read_only_sources": {
            "kline_cache": os.path.relpath(CACHE_PATH, BASE_DIR),
            "cache_updated_at": cache.get("updated_at"),
            "cache_last_date": cache.get("last_date"),
            "symbols_n": len(cache.get("symbols") or {}),
        },
        "date_range": {"first": dates[0] if dates else None, "last": dates[-1] if dates else None,
                       "days": len(dates)},
        "bars": bars,
        "scores": scores,
        "forecasts": forecasts,
        "output_dir": os.path.relpath(OUT_DIR, BASE_DIR),
        "layout": "bars/YYYY-MM-DD.jsonl · scores/YYYY-MM-DD.jsonl · forecasts/YYYY-MM-DD.jsonl",
        "boundary": ("离线研究层，不被 server.py 加载，不修改线上数据/42 份镜像/49 份定格哈希；"
                     "分数仅来自真实字段，06 当日影子层留空分数不写入；"
                     "forecasts 中 ai_forecast_confidence 与 frozen_prob 语义不同，禁止混用"),
    }
    atomic_io.atomic_write_json(os.path.join(OUT_DIR, "status.json"), status, indent=2)
    return status


if __name__ == "__main__":
    st = run()
    print("quant_research OK: %s -> %s | bars=%d(%d天) scores=%d(%d天) forecasts=%d(%d天) %.1fs" % (
        st["date_range"]["first"], st["date_range"]["last"],
        st["bars"]["rows"], st["bars"]["days"],
        st["scores"]["rows"], st["scores"]["days"],
        st["forecasts"]["rows"], st["forecasts"]["days"], st["elapsed_sec"]))
    sys.exit(0)
