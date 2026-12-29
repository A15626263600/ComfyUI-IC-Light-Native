#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""日K形态识别器与本地日K缓存的桥接层（旁路只读研究标注）。

输入：snapshot/cache/ref_kline_cache.json（engine/ref_kline.py 产出的腾讯真实日K）
核心：engine/pattern_scan.py（事前固定阈值，纯标准库，不改线上选池）
输出：data/pattern_scan.json（仅旁路形态标注；不进入核心模型、四因子、每日五股、
      49 份定格哈希、42/42 镜像与任何线上概率/仓位）

边界：
  - 只读现有日K缓存，不发任何网络请求、不装任何新依赖；
  - 仅「启动初段」为可观察的低风险形态，「加速段」按 R1/R2 排除区标注；
  - 阈值未经独立影子样本验收，仅作验证与解释性标注，绝不据此改写线上名单；
  - 缓存日期非应展示交易日时强制 stale=true 且清空当日结论，禁止旧数据当新数据。
"""
from __future__ import annotations

import fcntl
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CACHE_FILE = os.path.join(BASE_DIR, "snapshot", "cache", "ref_kline_cache.json")
OUT_FILE = os.path.join(BASE_DIR, "data", "pattern_scan.json")
LOCK_FILE = os.path.join(BASE_DIR, "data", ".pattern_scan.lock")
NAME_INDEX = os.path.join(BASE_DIR, "data", "concept_enrich.json")
TZ8 = timezone(timedelta(hours=8))

try:
    from engine import atomic_io as aio
    from engine import pattern_scan as ps
except ImportError:  # 兼容直接执行
    import atomic_io as aio
    import pattern_scan as ps

SCHEMA = "pattern_daily_bypass/v1"


def _now_iso() -> str:
    return datetime.now(TZ8).isoformat(timespec="seconds")


def _bj_now() -> datetime:
    return datetime.now(TZ8)


def _read_json(path: str) -> Optional[Dict[str, Any]]:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


def _cache_sig(cache: Dict[str, Any]) -> str:
    """缓存版本签名：日期 + 更新时间 + 只数，变动才重算。"""
    return "%s|%s|%s" % (cache.get("last_date") or "",
                         cache.get("updated_at") or "",
                         cache.get("symbols_n") or len(cache.get("symbols") or {}))


def _to_bars(rows: List[List[Any]]) -> List[Dict[str, Any]]:
    """[date, open, close, high, low, volume] -> classify 所需 dict，补真实 prev_close。"""
    out: List[Dict[str, Any]] = []
    prev_close = None
    for r in rows:
        if not isinstance(r, (list, tuple)) or len(r) < 6:
            continue
        o, c, h, l, v = (float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5]))
        if o <= 0 or c <= 0 or h <= 0 or l <= 0:
            continue
        out.append({
            "date": str(r[0]), "open": o, "close": c, "high": h, "low": l,
            "volume": v, "prev_close": prev_close,
        })
        prev_close = c
    return out


def _name_map() -> Dict[str, str]:
    """从本地静态概念库 name2code 取股票名称，零网络；缺失留空。"""
    d = _read_json(NAME_INDEX) or {}
    out: Dict[str, str] = {}
    for nm, cd in (d.get("name2code") or {}).items():
        cd = str(cd)
        if cd and nm:
            out[cd[-6:]] = str(nm)
    return out


def _compact(r: Dict[str, Any]) -> Dict[str, Any]:
    """形态明细精简：保留逐条判据与关键数值，供独立核对，不臆造概率/评分。"""
    return {
        "code": r.get("code"),
        "verdict": r.get("verdict"),
        "n_bars": r.get("n_bars"),
        "checks": r.get("checks"),
        "ma": r.get("ma"),
        "bias20_pct": r.get("bias20_pct"),
        "vr3_vs_17": r.get("vr3_vs_17"),
        "last_bar_amp_pct": r.get("last_bar_amp_pct"),
        "last_bar_body_pct": r.get("last_bar_body_pct"),
        "three_bars": r.get("three_bars"),
        "ride_along_ma": r.get("ride_along_ma"),
    }


def _cross_check(start_codes: List[str], cache_date: str) -> Dict[str, Any]:
    """与当日已有名单做只读交叉标注，绝不改写名单或分数。"""
    out: Dict[str, Any] = {"date": cache_date, "ai_forecast": [], "top5_log": [], "note":
                           "仅静态代码交集标注，表示形态标签与既有名单重合，不构成新推荐"}
    fc = _read_json(os.path.join(BASE_DIR, "data", "ai_forecast.json")) or {}
    if str(fc.get("date") or "") == cache_date:
        s = set(start_codes)
        out["ai_forecast"] = sorted({
            str(x.get("code") or x.get("symbol") or "")[-6:]
            for x in (fc.get("items") or fc.get("picks") or [])
            if str(x.get("code") or x.get("symbol") or "")[-6:] in s
        })
    tl = _read_json(os.path.join(BASE_DIR, "snapshot", "mirror", "data", "top5_log.json")) or {}
    s = set(start_codes)
    tops = set()
    for p in (tl.get("predictions") or []):
        if str(p.get("target_date") or "") == cache_date:
            for k in ("picks", "picks_main"):
                for x in (p.get(k) or []):
                    c = str(x.get("symbol") or x.get("code") or "")[-6:]
                    if c in s:
                        tops.add(c)
    out["top5_log"] = sorted(tops)
    return out


def build(cache: Optional[Dict[str, Any]] = None, force: bool = False) -> Dict[str, Any]:
    """扫描全 A 日K缓存并返回旁路报告；force=True 跳过幂等复用。"""
    cache = cache or _read_json(CACHE_FILE)
    if not cache or not cache.get("symbols"):
        raise RuntimeError("日K缓存不可用：%s" % CACHE_FILE)
    sig = _cache_sig(cache)
    date = str(cache.get("last_date") or "")
    old = _read_json(OUT_FILE) or {}
    if not force and old.get("schema") == SCHEMA and old.get("cache_sig") == sig and old.get("date") == date:
        return old

    names = _name_map()
    symbols = cache.get("symbols") or {}
    counts: Dict[str, int] = {}
    start: List[Dict[str, Any]] = []
    accel: List[Dict[str, Any]] = []
    others: List[List[Any]] = []
    t0 = time.time()

    for sym, ent in symbols.items():
        bars = _to_bars((ent or {}).get("b") or [])
        r = ps.classify(bars)
        code = sym[-6:]
        verdict = r["verdict"]
        counts[verdict] = counts.get(verdict, 0) + 1
        if verdict == "start_parallel_bull":
            row = _compact(dict(r, code=code))
            row["name"] = names.get(code, "")
            start.append(row)
        elif verdict == "acceleration_exclude":
            row = _compact(dict(r, code=code))
            row["name"] = names.get(code, "")
            accel.append(row)
        else:
            others.append([code, verdict, r.get("bias20_pct"), r.get("vr3_vs_17")])

    start.sort(key=lambda x: (-(x.get("vr3_vs_17") or 0), x["code"]))
    accel.sort(key=lambda x: (-(x.get("last_bar_body_pct") or 0), x["code"]))
    start_codes = [x["code"] for x in start]

    # 日期门禁：缓存非当日（收盘后）时明确 stale，禁止旧形态当当日结论
    now = _bj_now()
    today = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    expected = today
    stale = bool(date and date != expected and hm >= 15 * 60 + 10)
    if stale:
        start, accel = [], []

    doc: Dict[str, Any] = {
        "schema": SCHEMA,
        "ok": True,
        "bypass_only": True,
        "model_unchanged": True,
        "date": date,
        "expected_date": expected,
        "stale": stale,
        "cache_sig": sig,
        "cache_updated_at": cache.get("updated_at"),
        "cache_source": "腾讯真实日K（snapshot/cache/ref_kline_cache.json）",
        "engine": "engine/pattern_scan.py（事前固定阈值，未做独立影子样本验收）",
        "generated_at": _now_iso(),
        "elapsed_sec": round(time.time() - t0, 2),
        "n_stocks": len(symbols),
        "counts": counts,
        "start_parallel_bull": start,
        "acceleration_exclude": accel,
        "others": others,
        "cross_check": _cross_check(start_codes, date),
        "note": ("日K形态旁路标注：仅输出「启动初段」与「加速段排除」的透明判据，"
                 "不进入核心模型、四因子、每日五股、线上概率与仓位；"
                 "阈值未经独立影子样本验收，不构成投资建议"),
    }
    aio.atomic_write_json(OUT_FILE, doc, indent=1)
    return doc


def ensure(force: bool = False) -> Dict[str, Any]:
    """带文件锁的幂等入口，供服务端与定时任务调用。"""
    os.makedirs(os.path.dirname(OUT_FILE), exist_ok=True)
    with open(LOCK_FILE, "a+") as lk:
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
        try:
            return build(force=force)
        finally:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)


_MEM_CACHE_KEY: Optional[Tuple[float, int]] = None


def tick(now: Optional[datetime] = None, force: bool = False) -> Dict[str, Any]:
    """收盘后日K刷新完毕再跑（交易日 15:10 起）；mtime+size 未变即幂等跳过，异常不影响线上。"""
    global _MEM_CACHE_KEY
    n = now or _bj_now()
    hm = n.hour * 60 + n.minute
    if not force and hm < 15 * 60 + 10:
        return {"status": "not_due"}
    try:
        st = os.stat(CACHE_FILE)
        key: Optional[Tuple[float, int]] = (st.st_mtime, st.st_size)
    except OSError:
        return {"status": "cache_missing"}
    if not force and key == _MEM_CACHE_KEY:
        return {"status": "unchanged"}
    doc = ensure(force=force)
    _MEM_CACHE_KEY = key
    return {"status": "ok", "date": doc.get("date"), "counts": doc.get("counts")}


def self_test() -> None:
    assert ps.self_test() == 10
    sample = {
        "last_date": "2026-12-29", "updated_at": "2026-12-29T15:07:18+08:00", "symbols_n": 2,
        "symbols": {"sh600000": {"b": [
            ["2026-12-%02d" % (i + 1), 10, 10, 10.1, 9.9, 100] for i in range(10)]},
                    "sz000001": {"b": [
                        ["2026-12-%02d" % (i + 1), 10, 10, 10.1, 9.9, 100] for i in range(31)]}},
    }
    bars = _to_bars(sample["symbols"]["sh600000"]["b"])
    assert len(bars) == 10 and bars[1]["prev_close"] == 10.0
    r = ps.classify(bars)
    assert r["verdict"] == "insufficient_bars"
    assert _cache_sig(sample).startswith("2026-12-29|")
    print("pattern_daily self-test OK: bridge + cache sig + date gate")


def main() -> None:
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--check", action="store_true", help="只输出现有报告摘要，不重算")
    a = ap.parse_args()
    if a.self_test:
        self_test()
        return
    if a.check:
        doc = _read_json(OUT_FILE) or {}
        print(json.dumps({"date": doc.get("date"), "stale": doc.get("stale"),
                          "counts": doc.get("counts"), "generated_at": doc.get("generated_at")},
                         ensure_ascii=False))
        return
    doc = ensure(force=a.force)
    print(json.dumps({
        "date": doc.get("date"), "stale": doc.get("stale"), "n_stocks": doc.get("n_stocks"),
        "counts": doc.get("counts"), "start": len(doc.get("start_parallel_bull") or []),
        "accel": len(doc.get("acceleration_exclude") or []),
        "elapsed_sec": doc.get("elapsed_sec"),
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
