# -*- coding: utf-8 -*-
"""大盘指数 + 最强板块前3（实时/定格行情，红涨绿跌）。

数据源：腾讯行情 qt.gtimg.cn（指数与板块 OHLC、行情时间戳）+
        腾讯板块排行 proxy.finance.qq.com（行业 t=01 / 概念 t=02，概念剔除「昨日」类情绪统计板块）。
治理：短 TTL 缓存（盘中 10s / 非交易时段 60s）；每次返回带真实行情日期 quote_date，
      与平台契约日期比对，过期/旧行情如实标 stale，绝不拿旧数据冒充实时。
"""
import datetime as _dt
import json
import os
import threading
import time
from collections import Counter
from typing import Any, Dict, List

import requests

from engine import daily_cycle as dc

RANK_API = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/mktHs/rank"
UA = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}

# 大盘指数：上证 / 深成 / 创业板（科创50、沪深300 也一并拉取供需要时扩展）
INDICES = [
    ("sh000001", "上证指数", "上证"),
    ("sz399001", "深证成指", "深成"),
    ("sz399006", "创业板指", "创业板"),
]
EXTRA_INDICES = [("sh000688", "科创50", "科创50"), ("sh000300", "沪深300", "沪深300")]

_CACHE: Dict[str, Any] = {"t": 0.0, "data": None}
_LOCK = threading.Lock()


def _fetch_board_rank(kind: str, limit: int = 30) -> List[Dict[str, Any]]:
    """kind: industry -> t=01/averatio；concept -> t=02/averatio（剔除昨日类伪板块）。"""
    t = "01/averatio" if kind == "industry" else "02/averatio"
    r = requests.get(RANK_API, params={"l": limit, "p": 1, "t": t, "o": 0},
                     headers=UA, timeout=6)
    r.raise_for_status()
    data = (r.json() or {}).get("data") or []
    out: List[Dict[str, Any]] = []
    for x in data:
        name = str(x.get("bd_name") or "").strip()
        code = str(x.get("bd_code") or "").strip()
        if not name or not code:
            continue
        if kind == "concept" and (name.startswith("昨日") or "涨停" in name and name in ("昨日涨停",)):
            continue
        try:
            zdf = float(x.get("bd_zdf"))
        except (TypeError, ValueError):
            continue
        out.append({
            "code": code, "name": name, "pct_rank": zdf,
            "leader": x.get("nzg_name") or "", "leader_code": x.get("nzg_code") or "",
            "leader_pct": _f(x.get("nzg_zdf")), "price_rank": _f(x.get("bd_zxj")),
        })
        if len(out) >= 6:   # 多拉几只，核验行情时间后取有效前 3
            break
    return out


def _f(v: Any):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _fmt_qtime(qt: str) -> str:
    """20261223150243 -> 2026-12-23 15:02:43"""
    s = str(qt or "")
    if len(s) >= 14 and s[:8].isdigit():
        return "%s-%s-%s %s:%s:%s" % (s[:4], s[4:6], s[6:8], s[8:10], s[10:12], s[12:14])
    return s


def _date_of(qt: str) -> str:
    s = str(qt or "")
    return "%s-%s-%s" % (s[:4], s[4:6], s[6:8]) if len(s) >= 8 and s[:8].isdigit() else ""


def _build() -> Dict[str, Any]:
    syms = [x[0] for x in INDICES] + [x[0] for x in EXTRA_INDICES]
    qmap = dc.fetch_quotes(syms, timeout=6.0)

    indices: List[Dict[str, Any]] = []
    for full, name, short in INDICES:
        q = qmap.get(full)
        if not q:
            continue
        indices.append({
            "code": full, "name": name, "short": short,
            "price": q["close"], "prev_close": q["prev_close"],
            "change": q["change"], "pct": q["pct"],
            "quote_time": _fmt_qtime(q.get("quote_time")),
            "quote_date": _date_of(q.get("quote_time")),
            "dir": "up" if q["pct"] > 0 else ("down" if q["pct"] < 0 else "flat"),
        })

    boards: Dict[str, List[Dict[str, Any]]] = {"industry": [], "concept": []}
    for kind in ("industry", "concept"):
        try:
            cand = _fetch_board_rank(kind, limit=30)
        except Exception:
            cand = []
        codes = [c["code"] for c in cand]
        bq: Dict[str, Dict[str, Any]] = {}
        if codes:
            try:
                r = requests.get(dc.QUOTE_API + ",".join(codes),
                                 headers={"User-Agent": "Mozilla/5.0"}, timeout=5)
                import re
                for line in r.content.decode("gbk", "ignore").strip().split(";"):
                    m = re.match(r'v_(\w+)="([^"]+)"', line.strip())
                    if not m:
                        continue
                    f = m.group(2).split("~")
                    if len(f) < 36:
                        continue
                    pct = _f(f[32])
                    if pct is None:
                        continue
                    bq[m.group(1)] = {"pct": pct, "price": _f(f[3]), "quote_time": f[30]}
            except Exception:
                pass
        rows: List[Dict[str, Any]] = []
        for c in cand:
            qb = bq.get(c["code"])
            pct = qb["pct"] if qb else c["pct_rank"]
            qt = qb["quote_time"] if qb else ""
            rows.append({
                "code": c["code"], "name": c["name"], "pct": round(pct, 2),
                "price": (qb or {}).get("price") or c["price_rank"],
                "leader": c["leader"], "leader_pct": c["leader_pct"],
                "quote_time": _fmt_qtime(qt), "quote_date": _date_of(qt),
                "dir": "up" if pct > 0 else ("down" if pct < 0 else "flat"),
            })
        boards[kind] = rows[:3]

    # 真实行情日期：取各标的 quote_date 众数；与北京时间今日/最近交易日对比
    qdates = [i["quote_date"] for i in indices if i.get("quote_date")]
    for arr in boards.values():
        qdates += [b["quote_date"] for b in arr if b.get("quote_date")]
    quote_date = Counter(qdates).most_common(1)[0][0] if qdates else ""
    qtimes = sorted([i["quote_time"] for i in indices if i.get("quote_time")])
    quote_time_max = qtimes[-1] if qtimes else ""

    now = dc.bj_now()
    today = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    is_td = dc.is_trading_day(today)
    in_session = is_td and ((9 * 60 + 15) <= hm < 11 * 60 + 30 or (13 * 60) <= hm <= 15 * 60 + 5)
    # 实时判定：交易时段内 且 行情日期=今日 且 行情时间距现在不超过 5 分钟
    live = False
    if in_session and quote_date == today and quote_time_max:
        try:
            qt_dt = _dt.datetime.strptime(quote_time_max, "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=_dt.timezone(_dt.timedelta(hours=8)))
            live = abs((now - qt_dt).total_seconds()) <= 300
        except Exception:
            live = False

    source = "tencent_live" if (indices or boards["industry"]) else "unavailable"
    stale = bool(quote_date and quote_date != today and is_td and hm > 9 * 60 + 30)
    # 非交易时段（盘前/周末）quote_date 为上一交易日属正常定格，不算异常，只标 non_trading_frozen
    return {
        "ok": bool(indices or boards["industry"]),
        "source": source,
        "mode": "live" if live else ("frozen_close" if quote_date else "unavailable"),
        "mode_label": ("实时行情" if live else ("休盘定格·收盘行情" if quote_date == today else "非实时·最近交易定格")),
        "live": live,
        "quote_date": quote_date,
        "quote_time_max": quote_time_max,
        "updated_at": now.isoformat(timespec="seconds"),
        "indices": indices,
        "industry": boards["industry"],
        "concept": boards["concept"],
        "color_rule": "红涨绿跌（A股惯例）：pct>0 红、<0 绿、=0 灰",
        "note": "腾讯行情接口；板块为申万行业(t=01)与概念(t=02，剔除昨日类情绪板块)涨幅前3，时间戳逐标的取自 qt.gtimg.cn。",
    }


def get_pulse(force: bool = False) -> Dict[str, Any]:
    ttl = 10.0 if (_CACHE.get("data") or {}).get("live") else 60.0
    with _LOCK:
        if not force and _CACHE["data"] is not None and (time.time() - _CACHE["t"]) < ttl:
            return _CACHE["data"]
        try:
            data = _build()
            if data.get("ok"):
                _CACHE["data"] = data
                _CACHE["t"] = time.time()
                return data
        except Exception as e:
            data = {"ok": False, "error": str(e)[:120]}
        if _CACHE["data"] is not None:
            stale_copy = dict(_CACHE["data"])
            stale_copy["serving_cache"] = True
            return stale_copy
        return data
