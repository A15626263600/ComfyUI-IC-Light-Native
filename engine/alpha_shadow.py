# -*- coding: utf-8 -*-
"""平台 06「AI 连板选股」当日本地引擎影子层。

边界（不可突破）：
  - 不修改 data/alpha_signals.json（12-24 保真定格档案，属核心定格资产）；
  - 不改动主模型、四因子、每日五股、49 份定格哈希与任何已落盘名单；
  - 输出独立文件 data/alpha_shadow.json，仅作当日研究影子层；
  - 评分 score / 建议仓位 suggested_pos / 条件上涨概率 prob 一律留空，绝不臆造；
  - 候选来自东财公开涨停池当日真实数据；东财不可用时仅按同日降级到财联社涨停池
    （x-quote.cls.cn，带涨停原因题材），再不可用时才回退当日镜像快照；
    每一级均严格校验真实交易日，绝不用旧日期冒充，规则与证据逐项透明可核对。
"""
from __future__ import annotations

import datetime as dt
import json
import os
import threading
import time
from typing import Any, Dict, List, Optional, Set, Tuple

import requests

import engine.atomic_io as atomic_io
from engine.daily_cycle import bj_now, is_trading_day

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT_PATH = os.path.join(BASE_DIR, "data", "alpha_shadow.json")
FROZEN_PATH = os.path.join(BASE_DIR, "data", "alpha_signals.json")
ZT_MIRROR = os.path.join(BASE_DIR, "snapshot", "mirror", "api", "ext_ztpool.json")
AI_FORECAST = os.path.join(BASE_DIR, "data", "ai_forecast.json")
EVENT_RISK = os.path.join(BASE_DIR, "data", "event_risk.json")

ZT_URL = "https://push2ex.eastmoney.com/getTopicZTPool"
ZT_PARAMS = {
    "ut": "7eea3edcaed734bea9cbfc24409ed989",
    "dpt": "wz.ztzt",
    "Pageindex": 0,
    "pagesize": 300,
    "sort": "fbt:asc",
}
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"}
# 降级备胎：财联社涨停池（与东财不同域名、不同风控面），仅最近一个交易日，含涨停原因题材
CLS_URL = "https://x-quote.cls.cn/quote/index/up_down_analysis"
CLS_PARAMS_BASE = {"app": "CailianpressWeb", "os": "web", "sv": "8.7.9", "way": "last_px", "rever": 1}
CLS_TYPES = {"up": "up_pool", "broken": "up_open_pool"}
CLS_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.cls.cn/"}
TZ8 = dt.timezone(dt.timedelta(hours=8))

_LOCK = threading.Lock()
_LAST_RUN: float = 0.0
_TTL_SEC = 60.0


def _read_json(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _ymd(now: Optional[dt.datetime] = None) -> str:
    return (now or bj_now()).date().isoformat().replace("-", "")


def _iso(now: Optional[dt.datetime] = None) -> str:
    return (now or bj_now()).astimezone(TZ8).isoformat(timespec="seconds")


def _cls_date(rec: Dict[str, Any]) -> str:
    return "".join(ch for ch in str(rec.get("time") or "")[:10] if ch.isdigit())


def _cls_code(rec: Dict[str, Any]) -> str:
    c = str(rec.get("secu_code") or "").strip().lower()
    for pref in ("sh", "sz", "bj"):
        if c.startswith(pref):
            c = c[len(pref):]
    return c


def _fetch_cls_pool(ymd: str) -> Tuple[Optional[List[Dict[str, Any]]], str, Optional[str]]:
    """财联社涨停池降级备胎：仅接受与 ymd 完全一致的当日数据，映射到东财兼容结构。

    财联社无封单额/换手率/首封时间，这些字段保持 None（不臆造）；
    炸板次数用「财联社炸板池」当日交集标记曾开板（zbc=1，仅标记非次数）。
    """
    p = dict(CLS_PARAMS_BASE, type=CLS_TYPES["up"])
    r = requests.get(CLS_URL, params=p, headers=CLS_HEADERS, timeout=10)
    r.raise_for_status()
    d = r.json()
    if not isinstance(d, dict) or d.get("code") != 200 or not isinstance(d.get("data"), list):
        raise RuntimeError("cls_bad_response:" + str(d.get("code")))
    raw = d["data"]
    if not raw:
        raise RuntimeError("cls_empty_pool")
    dates = {_cls_date(rec) for rec in raw if isinstance(rec, dict) and _cls_date(rec)}
    if dates != {ymd}:
        raise RuntimeError("cls_date_mismatch:" + ",".join(sorted(dates)) or "")
    for rec in raw:
        if int(rec.get("num_stocks") or 0) != len(raw):
            raise RuntimeError("cls_count_mismatch")
    # 炸板池交集：仅用于标记「曾开板」，失败时不影响主流程
    broken_codes: Set[str] = set()
    try:
        bp = dict(CLS_PARAMS_BASE, type=CLS_TYPES["broken"])
        br = requests.get(CLS_URL, params=bp, headers=CLS_HEADERS, timeout=8)
        br.raise_for_status()
        bd = br.json()
        if isinstance(bd, dict) and bd.get("code") == 200 and isinstance(bd.get("data"), list):
            for rec in bd["data"]:
                if isinstance(rec, dict) and _cls_date(rec) == ymd:
                    broken_codes.add(_cls_code(rec))
    except Exception:
        pass

    pool: List[Dict[str, Any]] = []
    for rec in raw:
        if not isinstance(rec, dict):
            continue
        c = _cls_code(rec)
        if len(c) != 6 or not c.isdigit():
            continue
        reason = str(rec.get("up_reason") or "").strip()
        theme = reason.split("|", 1)[0].strip() if reason else ""
        boards = [str(b.get("secu_name") or "").strip() for b in (rec.get("plate") or []) if isinstance(b, dict)]
        boards = [b for b in boards if b]
        try:
            px = float(rec.get("last_px"))
            p_milli = int(round(px * 1000))
        except (TypeError, ValueError):
            p_milli = None
        pool.append({
            "c": c,
            "n": str(rec.get("secu_name") or "").strip(),
            "lbc": int(rec.get("limit_up_days") or 1),
            "zbc": 1 if c in broken_codes else 0,
            "fund": None,       # 财联社无封单额，不臆造
            "hs": None,         # 财联社无换手率，不臆造
            "fbt": None,        # 财联社无首封时间，不臆造
            "hybk": theme or (boards[0] if boards else "-"),
            "ltsz": None,
            "p": p_milli,
            "_cls_reason": reason[:40],
            "_cls_zbc_flag": True,
        })
    if not pool:
        raise RuntimeError("cls_empty_mapped_pool")
    return pool, "cls_up_pool_fallback", None


def _fetch_ztpool(ymd: str) -> Tuple[Optional[List[Dict[str, Any]]], str, Optional[str]]:
    """东财公开涨停池实时数据 → 财联社当日涨停池 → 当日镜像快照；绝不用旧日期冒充。"""
    p = dict(ZT_PARAMS, date=ymd)
    try:
        r = requests.get(ZT_URL, params=p, headers=HEADERS, timeout=10)
        r.raise_for_status()
        d = r.json()
        data = d.get("data") or {}
        qd = str(data.get("qdate") or "")
        pool = data.get("pool") or []
        if qd == ymd and isinstance(pool, list) and pool:
            return pool, "eastmoney_ztpool_realtime", None
        err = "qdate_mismatch"
    except Exception as e:
        err = "%s: %s" % (type(e).__name__, str(e)[:120])

    # 降级 1：财联社涨停池（独立域名/风控面，严格校验当日日期）
    try:
        pool, src, _ = _fetch_cls_pool(ymd)
        return pool, src, "eastmoney_unavailable:" + err
    except Exception as e:
        err += "; cls_fallback_failed:" + "%s: %s" % (type(e).__name__, str(e)[:120])

    # 降级 2：仅回退当日东财镜像快照
    snap = _read_json(ZT_MIRROR)
    if snap:
        qd = str((snap.get("data") or {}).get("qdate") or "")
        pool = (snap.get("data") or {}).get("pool") or []
        if qd == ymd and isinstance(pool, list) and pool:
            return pool, "eastmoney_ztpool_mirror_snapshot", "realtime_unavailable:" + err
    return None, "", err or "empty_pool"


def _eligible(p: Dict[str, Any]) -> bool:
    c = str(p.get("c") or "").strip()
    name = str(p.get("n") or "")
    if len(c) != 6 or not c.isdigit():
        return False
    if "ST" in name.upper() or "退" in name:
        return False
    if c.startswith(("30", "68", "8", "4")):  # 与 06 板块主板口径一致
        return False
    return True


def _bucket(lbc: int) -> str:
    if lbc >= 4:
        return "四板及以上"
    if lbc == 3:
        return "三板"
    if lbc == 2:
        return "二板"
    return "首板"


def _signal_codes() -> Tuple[Set[str], Set[str]]:
    """当日 AI 预测 / 参考组命中代码 + 08 事件判读高风险代码（仅作可解释证据）。"""
    hits: Set[str] = set()
    fc = _read_json(AI_FORECAST)
    if fc and str(fc.get("date") or "").replace("-", "") == _ymd():
        for it in (fc.get("items") or [])[:10]:
            c = str(it.get("code") or "").replace("sh", "").replace("sz", "").replace("bj", "")
            if len(c) == 6 and c.isdigit():
                hits.add(c)
    risk: Set[str] = set()
    ev = _read_json(EVENT_RISK)
    if ev and str(ev.get("date") or "") == _ymd():
        for r in (ev.get("risks") or []):
            c = str(r.get("code") or "").replace("sh", "").replace("sz", "").replace("bj", "")
            if len(c) == 6 and c.isdigit() and ("高" in str(r.get("level") or "") or "高风险" in str(r.get("risk") or "")):
                risk.add(c)
    return hits, risk


def _rank(p: Dict[str, Any], hits: Set[str], risk: Set[str]) -> Tuple[float, Dict[str, Any], List[str]]:
    c = str(p.get("c"))
    lbc = int(p.get("lbc") or 1)
    zbc = int(p.get("zbc") or 0)
    is_cls = bool(p.get("_cls_zbc_flag"))
    fund_yi = float(p.get("fund")) / 1e8 if p.get("fund") is not None else None
    hs = float(p.get("hs")) if p.get("hs") is not None else None
    fbt = int(p.get("fbt") or 0)
    s = 0.0
    fac: Dict[str, Any] = {
        "连板": lbc,
        "炸板": zbc,
        "封单亿": round(fund_yi, 2) if fund_yi is not None else "无源",
        "换手%": round(hs, 1) if hs is not None else "无源",
    }
    reasons: List[str] = []

    if lbc >= 3:
        s += 3.0
        reasons.append("%d连板高度" % lbc)
    elif lbc == 2:
        s += 2.0
        reasons.append("2连板")
    else:
        s += 0.8
        reasons.append("首板")
    if is_cls:
        # 财联社无炸板次数，不能把「无记录」当作「零炸板」加分
        if zbc > 0:
            s -= 0.6
            reasons.append("曾开板(财联社炸板池)")
        else:
            reasons.append("炸板次数无源")
    elif zbc == 0:
        s += 1.5
        reasons.append("零炸板")
    else:
        s -= min(2.0, 0.6 * zbc)
        reasons.append("炸板%d次" % zbc)
    if fund_yi is not None:
        if fund_yi >= 1.0:
            s += 1.2
            reasons.append("封单%.2f亿" % fund_yi)
        elif fund_yi >= 0.3:
            s += 0.6
            reasons.append("封单%.2f亿" % fund_yi)
    if hs is not None:
        if 4 <= hs <= 22:
            s += 0.6
            reasons.append("换手%.1f%%适中" % hs)
        elif hs > 30:
            s -= 0.5
            reasons.append("换手%.1f%%偏高" % hs)
    if fbt and fbt <= 100000:
        s += 0.4
        reasons.append("早盘封板")
    if c in hits:
        s += 1.0
        reasons.append("当日AI预测/参考组命中")
    if c in risk:
        s -= 1.5
        reasons.append("08事件判读高风险")
    if p.get("_cls_reason"):
        fac["财联社题材"] = str(p["_cls_reason"])[:28]
    fac["规则分(仅排序)"] = round(s, 2)
    return s, fac, reasons


def _cycle(pool: List[Dict[str, Any]], src: str, fetched_at: Optional[str]) -> Dict[str, Any]:
    count = len(pool)
    lbc = [int(p.get("lbc") or 1) for p in pool]
    max_board = max(lbc) if lbc else 0
    ge2 = sum(1 for x in lbc if x >= 2)
    broken = sum(1 for p in pool if int(p.get("zbc") or 0) > 0)
    br = round(broken / count, 4) if count else None
    if br is not None and br >= 0.4 and max_board <= 3:
        phase = "退潮"
    elif count >= 80 and max_board >= 5:
        phase = "高潮"
    elif count >= 45 and max_board >= 3:
        phase = "发酵"
    elif count >= 25:
        phase = "修复"
    else:
        phase = "冰点"
    return {
        "phase": phase,
        "cap": None,  # 无真实仓位模型，留空不臆造
        "count": count,
        "max_board": max_board,
        "ge2": ge2,
        "break_rate": br,
        "note": "涨停家数/最高连板/连板梯队/曾开板占比来自%s当日涨停池真实统计（%s，%s）；情绪周期为透明规则分级，建议总仓位无真实来源留空" % (
            "财联社" if src.startswith("cls_") else "东财", src, str(fetched_at or _iso())[:19]),
    }


def _item(p: Dict[str, Any], fac: Dict[str, Any], reasons: List[str], hits: Set[str],
          risk: Set[str], is_hold: bool) -> Dict[str, Any]:
    c = str(p.get("c"))
    lbc = int(p.get("lbc") or 1)
    note = ("本地引擎当日研究影子层%s · 可解释规则候选（%s）· 非原 06 高胜率模型评分，"
            "评分/仓位/概率留空" % (" · 财联社涨停池降级源" if p.get("_cls_zbc_flag") else "", "、".join(reasons[:4])))
    if c in hits:
        note += " · 当日AI预测/参考组命中"
    if c in risk:
        note += " ⚠ 08事件判读高风险"
    return {
        "code": c,
        "name": str(p.get("n") or ""),
        "board": str(p.get("hybk") or "-"),
        "lbc": lbc,
        "fbt": p.get("fbt"),
        "zbc": int(p.get("zbc") or 0),
        "hs": round(float(p["hs"]), 2) if p.get("hs") is not None else None,
        "ltsz": p.get("ltsz"),
        "fund": p.get("fund"),
        "price": round(float(p.get("p") or 0) / 1000.0, 2) if p.get("p") else None,
        "score": None,
        "suggested_pos": None,
        "prob": None,
        "factor_detail": json.dumps(fac, ensure_ascii=False),
        "reason": "、".join(reasons),
        "bucket": "首板" if lbc <= 1 else ("二板" if lbc == 2 else "高位"),
        "bucket_name": _bucket(lbc),
        "source": "local_engine_shadow",
        "decision": "持仓" if is_hold else "观察",
        "note": note,
    }


def build(now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """生成当日 06 影子层；不修改任何核心定格数据。"""
    now = now or bj_now()
    ymd = _ymd(now)
    with _LOCK:
        global _LAST_RUN
        if not force and time.time() - _LAST_RUN < _TTL_SEC:
            cached = _read_json(OUT_PATH)
            if cached and str(cached.get("date") or "") == ymd:
                return cached
        pool, src, err = _fetch_ztpool(ymd)
        if not pool:
            return {"ok": False, "date": ymd, "error": err or "ztpool_unavailable",
                    "generated_at": _iso(now), "source": "local_engine_shadow"}
        rows = [p for p in pool if _eligible(p)]
        hits, risk = _signal_codes()
        ranked = []
        for p in rows:
            s, fac, reasons = _rank(p, hits, risk)
            ranked.append((s, p, fac, reasons))
        ranked.sort(key=lambda x: (-x[0], -(int(x[1].get("lbc") or 1)), -float(x[1].get("fund") or 0)))

        holds: List[Dict[str, Any]] = []
        watch: List[Dict[str, Any]] = []
        cls_fallback = src.startswith("cls_")
        for s, p, fac, reasons in ranked:
            fund_ok = (float(p["fund"]) > 0) if p.get("fund") is not None else cls_fallback
            if (len(holds) < 3 and int(p.get("zbc") or 0) == 0
                    and fund_ok and int(p.get("lbc") or 1) >= 1):
                holds.append(_item(p, fac, reasons, hits, risk, True))
            elif len(watch) < 12:
                watch.append(_item(p, fac, reasons, hits, risk, False))
            if len(holds) >= 3 and len(watch) >= 12:
                break

        frozen = _read_json(FROZEN_PATH) or {}
        doc = {
            "date": ymd,
            "model": "local-shadow-v1",
            "source": "local_engine_shadow",
            "ok": True,
            "generated_at": _iso(now),
            "note": ("本地引擎当日研究影子层：%s公开涨停池（%s）+ 当日 AI 预测/参考组/08 事件判读"
                     "交叉标注，透明规则排序；不改动 12-24 定格档案、核心模型、四因子与任何已落盘名单，"
                     "评分/仓位/概率留空不臆造，不构成投资建议" % (
                         "财联社（东财降级备胎）" if cls_fallback else "东财", src)),
            "data_source": src,
            "data_warning": err,
            "cycle": _cycle(rows, src, (pool[0] or {}).get("fetched_at")),
            "holds": holds,
            "watch": watch,
            "stats": frozen.get("stats") or {"n": 0, "hit_rate": None, "avg_return": None, "profit_factor": None},
        }
        atomic_io.atomic_write_json(OUT_PATH, doc, indent=2)
        _LAST_RUN = time.time()
        return doc


def tick(now: Optional[dt.datetime] = None) -> Optional[Dict[str, Any]]:
    """供 daily_cycle 每 20s 调用；仅交易日盘中自动刷新，内部 60s 节流。"""
    now = now or bj_now()
    hm = now.hour * 60 + now.minute
    if not is_trading_day(now.date().isoformat()) or not (9 * 60 + 25 <= hm < 15 * 60 + 5):
        return None
    try:
        return build(now=now, force=False)
    except Exception:
        return None


def ensure(force: bool = False) -> Dict[str, Any]:
    """供 API 路由调用；当日缓存存在即复用，?refresh=1 强制重算。"""
    ymd = _ymd()
    cached = _read_json(OUT_PATH)
    if not force and cached and str(cached.get("date") or "") == ymd and cached.get("ok"):
        return cached
    return build(force=True)


def self_test() -> None:
    doc = build(force=True)
    assert doc.get("ok") is True, doc.get("error")
    assert doc["date"] == _ymd()
    assert doc["source"] == "local_engine_shadow"
    assert doc["cycle"]["cap"] is None
    for it in (doc["holds"] + doc["watch"]):
        assert it["score"] is None and it["suggested_pos"] is None and it["prob"] is None
    assert len(doc["holds"]) <= 3 and len(doc["watch"]) <= 12
    cls_n = 0
    if is_trading_day(bj_now().date().isoformat()):
        cls_pool, cls_src, _ = _fetch_cls_pool(_ymd())
        assert cls_src == "cls_up_pool_fallback" and cls_pool
        assert all(len(str(p.get("c") or "")) == 6 and str(p.get("c")).isdigit() for p in cls_pool)
        assert all(p.get("fund") is None and p.get("hs") is None for p in cls_pool)
        cls_n = len(cls_pool)
    print("alpha_shadow self-test OK: date=%s holds=%d watch=%d phase=%s cls_fallback=%d" % (
        doc["date"], len(doc["holds"]), len(doc["watch"]), doc["cycle"]["phase"], cls_n))


if __name__ == "__main__":
    self_test()
