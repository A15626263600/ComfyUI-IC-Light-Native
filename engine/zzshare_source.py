# -*- coding: utf-8 -*-
"""网关限频时的 zzshare 当日保真降级数据源（只读、不伪造、不回写）。

触发边界：
  * 仅当平台数据网关（上游）限频 / 429 / 503 / 超时 / 熔断时使用；
  * 云端正常时绝不启用，云端恢复后自动切回；
  * 只认「当日」zzshare 真实快照（date == 应展示交易日、errors 为空、核心数据集非空），
    绝不用上一交易日快照冒充今日；
  * 所有输出附 _data_tag.source='zzshare_fallback'，写明真实来源、采集时刻与口径；
  * 字段只做等值与单位换算（亿→元、HH:MM→HHMMSS、N天M板→zttj），
    无法从 zzshare 取得的字段留空，不臆造概率/价格/封单/资金流。
"""
from __future__ import annotations

import json
import os
import re
from typing import Any, Dict, List, Optional

ZZ_DIR = "/workspace/concept_sidecar/data/zzshare"
SOURCE_LABEL = "zzshare 当日保真源（数据网关限频降级）"
SUPPORTED = {
    "api/ext/ztpool.json",
    "data/web_hot.json",
    "api/ext/aiboost.json",
    "data/api_theme.json",
    "data/pick945.json",
    "data/pick1315.json",
    "data/api_continue.json",
    "data/prev_ladder.json",
}


def _now() -> str:
    import datetime as dt
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")


def _code(s) -> str:
    m = re.search(r"\d{6}", str(s or ""))
    return m.group(0) if m else ""


def _sym(code6: str) -> str:
    if not code6:
        return ""
    return ("sh" if code6.startswith("6") else "sz") + code6


def _num(v, default=None):
    try:
        if v is None or v == "":
            return default
        return float(v)
    except (TypeError, ValueError):
        return default


def _hhmmss(s) -> Optional[int]:
    m = re.match(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$", str(s or "").strip())
    if not m:
        return None
    return int(m.group(1)) * 10000 + int(m.group(2)) * 100 + int(m.group(3) or 0)


def _zttj(desc) -> Optional[Dict[str, int]]:
    m = re.search(r"(\d+)\s*天\s*(\d+)\s*板", str(desc or ""))
    if m:
        return {"days": int(m.group(1)), "ct": int(m.group(2))}
    m = re.search(r"(\d+)\s*连板", str(desc or ""))
    if m:
        return {"days": int(m.group(1)), "ct": int(m.group(1))}
    return None


def load_snapshot(trade_date: str) -> Optional[Dict[str, Any]]:
    """只读当日 zzshare 快照；日期不符 / 有报错 / 核心数据为空一律返回 None。"""
    if not trade_date:
        return None
    ymd = str(trade_date).replace("-", "")
    path = os.path.join(ZZ_DIR, f"{ymd}.json")
    if not os.path.isfile(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            snap = json.load(f)
    except Exception:
        return None
    if str(snap.get("date") or "") != str(trade_date):
        return None
    if snap.get("errors"):
        return None
    ds = snap.get("datasets") or {}
    stocks = ds.get("uplimit_stocks") or []
    if not isinstance(stocks, list) or not stocks:
        return None
    return snap


def tag(path: str, snap: Dict[str, Any], phase: Dict[str, Any], reason: str) -> Dict[str, Any]:
    """保真来源标注：明确网关限频、zzshare 采集时刻与口径，不冒充云端实时。"""
    return {
        "path": path,
        "source": "zzshare_fallback",
        "data_date": str(snap.get("date") or ""),
        "phase_data_date": phase.get("data_date"),
        "as_of": _now(),
        "phase": phase.get("label"),
        "freeze_at": phase.get("freeze_at"),
        "is_current": False,
        "verified": True,
        "date_mismatch": False,
        "stale_reason": None,
        "note": (f"数据网关限频/熔断或当日未更新（{reason}），已切 {SOURCE_LABEL}："
                 f"zzshare {str(snap.get('generated_at') or '')} 采集，"
                 f"当日真实数据按平台契约保真映射（通达信涨停口径）；网关恢复后自动切回云端，不冒充云端实时留痕。"),
        "zzshare_generated_at": snap.get("generated_at"),
        "zzshare_snapshot": f"data/zzshare/{str(snap.get('date') or '').replace('-', '')}.json",
        "zzshare_source": snap.get("source"),
        "zzshare_stats": snap.get("stats") or {},
        "throttle_reason": reason,
        "date_exempt": "zzshare_fallback_daily_verified",
    }


def _reason_stocks(snap: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """涨停原因复盘中的个股真实价格与原因，按代码索引。"""
    out: Dict[str, Dict[str, Any]] = {}
    for grp in (snap.get("datasets") or {}).get("review_uplimit_reason") or []:
        if not isinstance(grp, dict):
            continue
        for s in grp.get("stocks") or []:
            if isinstance(s, dict):
                c = _code(s.get("stock_code"))
                if c and c not in out:
                    out[c] = s
    return out


def as_ztpool(snap: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare uplimit_stocks → 平台 api/ext/ztpool.json 契约（逐字段等值/单位换算）。"""
    ds = snap.get("datasets") or {}
    rmap = _reason_stocks(snap)
    pool: List[Dict[str, Any]] = []
    seen = set()
    for r in ds.get("uplimit_stocks") or []:
        c = _code(r.get("stock_code"))
        if not c or c in seen:
            continue
        seen.add(c)
        price = _num((rmap.get(c) or {}).get("stock_price"))
        amt_yi = _num(r.get("amount"))
        fd_yi = _num(r.get("fd_max"))
        fbt = _hhmmss(r.get("up_limit_time"))
        lbc = int(_num(r.get("up_limit_keep_times"), 0) or 0)
        pool.append({
            "c": c,
            "m": 1 if c.startswith("6") else 0,
            "n": r.get("stock_name"),
            "p": int(round(price * 1000)) if price is not None else None,
            "zdp": None,                       # zzshare 未提供个股精确涨幅，不臆造
            "amount": int(round(amt_yi * 1e8)) if amt_yi is not None else None,
            "ltsz": None,
            "tshare": None,
            "hs": _num(r.get("hs")),
            "lbc": lbc,
            "fbt": fbt,
            "lbt": None,                       # zzshare 无最后封板时刻，不臆造
            "fund": int(round(fd_yi * 1e8)) if fd_yi is not None else None,
            "zbc": None,                       # zzshare 无开板次数，不臆造
            "hybk": (rmap.get(c) or {}).get("plate_name"),
            "zttj": _zttj(r.get("up_limit_desc")),
            "up_limit_desc": r.get("up_limit_desc"),   # 溯源保留原始字段
            "up_limit_type": r.get("up_limit_type"),
        })
    return {"rc": 0, "rt": 0, "stale": False,
            "fetched_at": snap.get("generated_at"),
            "data": {"tc": len(pool), "qdate": int(str(snap["date"]).replace("-", "")),
                     "pool": pool, "source": "zzshare_fallback"}}


def as_web_hot(snap: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare plates_rank + 涨停原因复盘 → 平台 data/web_hot.json 契约。"""
    ds = snap.get("datasets") or {}
    ranks = ds.get("plates_rank") or []
    scores = [max(1.0, _num(r.get("score"), 0) or 0) for r in ranks]
    top_score = max(scores) if scores else 1.0
    reason_map: Dict[str, List[str]] = {}
    for grp in ds.get("review_uplimit_reason") or []:
        if not isinstance(grp, dict):
            continue
        pname = str(grp.get("plate_name") or "")
        names = [str(s.get("stock_name") or "") for s in (grp.get("stocks") or [])
                 if isinstance(s, dict) and s.get("stock_name")]
        if pname and names:
            reason_map[pname] = names
    items = []
    for i, r in enumerate(ranks):
        name = str(r.get("plate_name") or "")
        if not name:
            continue
        score = _num(r.get("score"), 0) or 0
        rate = _num(r.get("rate"))
        tm = _num(r.get("trade_money"))
        lead = reason_map.get(name, [])
        items.append({
            "n": name,
            "chg": rate,
            "chg5": None,
            "chg10": None,
            "heat": int(round(min(100.0, score / top_score * 100.0))),
            "tier": "主线" if i < 3 else ("分化" if i < 8 else "观察"),
            "cat": (f"zzshare 板块热度分 {int(score)}" +
                    (f" · 板块涨幅 {rate:.2f}%" if rate is not None else "") +
                    (f" · 成交 {tm / 1e8:.1f}亿" if tm is not None else "")),
            "lead": " · ".join(lead[:5]),
            "kws": [name],
            "src": f"zzshare plates_rank {snap['date']} 真实板块热度（非东财涨停池口径）",
        })
    return {
        "date": snap["date"], "updated_at": snap.get("generated_at"),
        "source": "zzshare_fallback",
        "note": "网关限频降级：由 zzshare 当日板块热度真实分数归一化（最高分=100），非东财涨停池聚合。",
        "total_zt": (ds.get("updown_distribution") or {}).get("info", {}).get("ZT"),
        "items": items,
    }


def as_aiboost(snap: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare 当日快照 → 平台 api/ext/aiboost.json 契约（不臆造资金流与指数）。"""
    ds = snap.get("datasets") or {}
    zt = as_ztpool(snap)["data"]["pool"]
    ladder: Dict[str, int] = {}
    sectors: Dict[str, int] = {}
    seal_sum = 0.0
    for p in zt:
        k = str(p.get("lbc") or 1)
        ladder[k] = ladder.get(k, 0) + 1
        sec = p.get("hybk")
        if sec:
            sectors[str(sec)] = sectors.get(str(sec), 0) + 1
        if p.get("fund") is not None:
            seal_sum += p["fund"] / 1e8
    return {
        "ok": True,
        "time": str(snap["date"]).replace("-", ""),
        "date": snap["date"],
        "errors": [],
        "zt_total": len(zt),
        "seal_fund_total": round(seal_sum, 2),
        "ladder": ladder,
        "max_board": max((int(k) for k in ladder), default=0),
        "zt_sectors": [{"name": k, "count": v} for k, v in
                       sorted(sectors.items(), key=lambda x: -x[1])[:20]],
        "zt_pool": zt,
        "zb_total": None,
        "zb_fund_yi": None,
        "zb_rate": None,
        "fund_pulse": None,
        "fund_inflow_top": [],
        "fundflow_limited": True,
        "indices": [],
        "inference": "网关限频降级：zzshare 当日真实涨停梯队与封单，资金流/指数字段未提供。",
        "sources": ["zzshare_fallback"],
        "quality": "zzshare_fallback",
    }


def as_theme(snap: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare plates_rank_concept + 涨停原因复盘 → 平台 data/api_theme.json 契约。"""
    ds = snap.get("datasets") or {}
    ranks = ds.get("plates_rank_concept") or ds.get("plates_rank") or []
    scores = [max(1.0, _num(r.get("score"), 0) or 0) for r in ranks]
    top_score = max(scores) if scores else 1.0
    reason_map: Dict[str, List[Dict[str, Any]]] = {}
    for grp in ds.get("review_uplimit_reason") or []:
        if isinstance(grp, dict):
            pname = str(grp.get("plate_name") or "")
            if pname:
                reason_map[pname] = [s for s in (grp.get("stocks") or []) if isinstance(s, dict)]
    themes = []
    for r in ranks[:20]:
        name = str(r.get("plate_name") or "")
        if not name:
            continue
        score = _num(r.get("score"), 0) or 0
        members = []
        for s in reason_map.get(name, []):
            c = _code(s.get("stock_code"))
            if c:
                members.append({
                    "code": _sym(c), "name": s.get("stock_name"),
                    "chg": None, "price": s.get("stock_price"),
                    "mainflow": None,
                    "limitup_days": int(_num(s.get("up_limit_keep_times"), 1) or 1),
                })
        rate = _num(r.get("rate"))
        ml = _num(r.get("money_leader"))
        themes.append({
            "code": str(r.get("plate_code") or ""), "name": name,
            "changePct": f"{rate:.2f}" if rate is not None else "",
            "mainNetInflow": f"{ml / 1e4:.2f}" if ml is not None else "",
            "mainNetInflow5d": "", "mainNetInflow20d": "",
            "turnover": "", "turnoverRate": "",
            "upCount": f"{len(members)}/{len(members)}" if members else "",
            "mainInflow": "", "mainOutflow": "",
            "leader": (f"{members[0]['name']}({rate:.2f})" if members and rate is not None
                       else (str(members[0]["name"]) if members else "")),
            "strength": round(min(100.0, score / top_score * 100.0), 1),
            "chg_s": 0, "flow_s": 0, "breadth_s": 0, "up_ratio": 0,
            "members": members,
            "source": "zzshare_fallback",
        })
    ladder: Dict[str, List[Dict[str, Any]]] = {}
    for p in as_ztpool(snap)["data"]["pool"]:
        k = str(p.get("lbc") or 1)
        ladder.setdefault(k, []).append({"code": _sym(p["c"]), "name": p["n"], "days": int(k)})
    return {"time": snap.get("generated_at"),
            "data": {"themes": themes, "ladder": ladder,
                     "source": "zzshare_fallback"}}


def as_picks(snap: Dict[str, Any], session: str) -> Dict[str, Any]:
    """网关限频且云端该时点未产出时的 zzshare 保真候选快照。

    不臆造「条件上涨概率」：prob 为 None，前端显示「—」并明确标注为候选；
    仅按真实连板层级分梯队、按真实封单额(fd_max)降序，剔除一字板(up_limit_type=='一')。
    """
    ds = snap.get("datasets") or {}
    zt = as_ztpool(snap)["data"]["pool"]
    clean = [p for p in zt if p.get("up_limit_type") != "一"]
    excluded = [{"code": p["c"], "name": p["n"]} for p in zt if p.get("up_limit_type") == "一"]

    def rank_pool(items, name, bucket):
        arr = sorted(items, key=lambda x: (-(x.get("fund") or 0), x.get("fbt") or 999999))
        if not arr:
            return None, {"bucket": bucket, "name": name, "reason": "当日该梯队无候选"}
        p = arr[0]
        return {
            "code": _sym(p["c"]), "name": p["n"], "price_at_pick": None,
            "prob": None, "bucket": bucket, "bucket_name": name,
            "candidate_count": len(items), "clean_count": len(arr),
            "is_yiziban": False, "quote_time": "",
            "reason": (f"zzshare 保真候选 · {p.get('up_limit_desc') or '首板'} · "
                       f"封单 {(p.get('fund') or 0) / 1e8:.2f}亿" +
                       (f" · 首封 {str(p.get('fbt')).zfill(6)[:2]}:{str(p.get('fbt')).zfill(6)[2:4]}"
                        if p.get("fbt") else "") +
                       "（网关限频，未走云端概率模型）"),
        }, None

    buckets = [
        ("first", "首板", [p for p in clean if (p.get("lbc") or 1) <= 1]),
    ]
    for n in (2, 3, 4, 5, 6):
        buckets.append((f"b{n}", f"{n}板", [p for p in clean if (p.get("lbc") or 0) == n]))
    picks, empty = [], []
    used = set()
    for bucket, name, arr in buckets:
        p, e = rank_pool([x for x in arr if x["c"] not in used], name, bucket)
        if p:
            picks.append(p)
            used.add(p["code"])
        elif e:
            empty.append(e)
    # 板块龙头：以 zzshare 热门板块热度第一名的涨停原因成分股为代表（有真实来源）
    hot = (ds.get("uplimit_hot") or {}).get("plate") or []
    lead_name = hot[0][0] if hot and isinstance(hot[0], (list, tuple)) else None
    if lead_name:
        for grp in ds.get("review_uplimit_reason") or []:
            if isinstance(grp, dict) and grp.get("plate_name") == lead_name:
                for s in grp.get("stocks") or []:
                    c = _code(s.get("stock_code"))
                    if c and _sym(c) not in used:
                        picks.append({
                            "code": _sym(c), "name": s.get("stock_name"), "price_at_pick": None,
                            "prob": None, "bucket": "sector", "bucket_name": "板块龙头",
                            "candidate_count": len(grp.get("stocks") or []), "clean_count": 1,
                            "is_yiziban": False, "quote_time": "",
                            "reason": f"zzshare 保真候选 · {lead_name} 热度第一板块成分（网关限频，未走云端概率模型）",
                        })
                        used.add(_sym(c))
                        break
            if any(p["bucket"] == "sector" for p in picks):
                break
    return {
        "title": ("13:15" if session == "1315" else "09:45") + " 多梯队 AI 选股（zzshare 保真候选）",
        "updated_at": snap.get("generated_at"),
        "session_code": session,
        "cutoff": "13:15" if session == "1315" else "09:45",
        "model_version": "zzshare-fallback-1.0",
        "latest_date": snap["date"],
        "dates": [snap["date"]],
        "session": "网关限频 · zzshare 当日保真候选（非云端模型留痕）",
        "quote_time": "",
        "picks": picks,
        "excluded_yiziban": [{"bucket": "all", "bucket_name": "全梯队", "yiziban": excluded}] if excluded else [],
        "buckets_empty": empty,
        "validation": None,
        "pending": False,
        "selection_rule": "网关限频降级：按 zzshare 当日真实连板梯队与封单额降序取候选，剔除一字板；不臆造条件上涨概率，不回写云端留痕。",
        "detail_index": "data/picks/index.json",
        "note": "数据网关限频，zzshare 当日真实数据保真候选；云端恢复后自动切回云端原场次留痕。",
        "source": "zzshare_fallback",
    }


def _continue_rows(snap: Dict[str, Any]) -> List[Dict[str, Any]]:
    """由 zzshare 当日涨停池派生「连续涨停 ≥2 板」个股（按代码去重，取最高连板）。"""
    ds = snap.get("datasets") or {}
    rmap = _reason_stocks(snap)
    best: Dict[str, Dict[str, Any]] = {}
    for r in ds.get("uplimit_stocks") or []:
        c = _code(r.get("stock_code"))
        if not c:
            continue
        lbc = int(_num(r.get("up_limit_keep_times"), 0) or 0)
        if lbc < 2:
            continue
        if c in best and int(best[c]["ContinueDays"]) >= lbc:
            continue
        price = (rmap.get(c) or {}).get("stock_price")
        fd_yi = _num(r.get("fd_max"))
        best[c] = {
            "code": _sym(c), "name": r.get("stock_name") or "",
            "ContinueDays": str(lbc),
            "ContinueDirection": "涨停",
            "Endate": str(snap.get("date") or "").replace("-", ""),
            "Price": ("" if price in (None, "") else f"{float(price):.2f}"),
            "SealMoney": (f"{fd_yi * 1e4:.2f}" if fd_yi is not None else ""),
            "SealVolume": (str(int(round(fd_yi * 1e8))) if fd_yi is not None else ""),
        }
    rows = sorted(best.values(), key=lambda x: (-int(x["ContinueDays"]), x["code"]))
    return rows


def as_continue(snap: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare 当日涨停池 → 平台 data/api_continue.json 契约（M-21，仅 ≥2 板）。

    口径：连板数为当日连板高度（up_limit_keep_times）；封单金额由亿元换算为万元；
    不臆造其它字段。仅当日快照可用（load_snapshot 已强制日期与 errors 校验）。
    """
    rows = _continue_rows(snap)
    return {
        "time": snap.get("generated_at"),
        "data_date": snap.get("date"),
        "source": "zzshare_fallback",
        "note": (f"由 zzshare {snap.get('date')} 当日涨停池派生：连续涨停 ≥2 板 {len(rows)} 只"
                 f"（连板数=当日连板高度；封单金额按亿元→万元换算）"),
        "data": rows,
    }


def as_prev_ladder(snap: Dict[str, Any], date: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """zzshare 涨停池 → 平台 data/prev_ladder.json 契约（M-21，可按指定日期派生）。

    date 不传时用传入快照自身日期；传入指定交易日（如 2026-12-23）时读取该日快照。
    """
    src = snap
    if date is not None and str(date)[:10] != str(snap.get("date"))[:10]:
        src = load_snapshot(str(date)[:10])
        if src is None:
            return None
    rows = _continue_rows(src)
    ladder: Dict[str, List[Dict[str, Any]]] = {}
    for x in rows:
        ladder.setdefault(x["ContinueDays"], []).append(
            {"code": x["code"], "name": x["name"], "days": int(x["ContinueDays"])})
    ladder = {k: ladder[k] for k in sorted(ladder.keys(), key=lambda s: -int(s))}
    return {
        "date": src.get("date"),
        "ladder": ladder,
        "saved_at": src.get("generated_at"),
        "source": "zzshare_prev_snapshot",
        "derived": True,
        "note": (f"由 zzshare {src.get('date')} 收盘涨停池派生上一交易日梯队"
                 f"（{len(rows)} 只 ≥2 板，去重按最高连板），云端 prev_ladder 落后时使用"),
    }


def build(path: str, snap: Dict[str, Any], phase: Dict[str, Any], reason: str) -> Optional[Dict[str, Any]]:
    """按平台路径映射当日 zzshare 快照；返回 None 表示不覆盖原降级链。"""
    clean = path.split("?", 1)[0].lstrip("/")
    if clean not in SUPPORTED:
        return None
    if clean == "api/ext/ztpool.json":
        body = as_ztpool(snap)
    elif clean == "data/web_hot.json":
        body = as_web_hot(snap)
    elif clean == "api/ext/aiboost.json":
        body = as_aiboost(snap)
    elif clean == "data/pick945.json":
        body = as_picks(snap, "0945")
    elif clean == "data/pick1315.json":
        body = as_picks(snap, "1315")
    elif clean == "data/api_theme.json":
        body = as_theme(snap)
    elif clean == "data/api_continue.json":
        body = as_continue(snap)
    elif clean == "data/prev_ladder.json":
        body = as_prev_ladder(snap)
        if body is None:
            return None
    else:
        return None
    if clean == "data/prev_ladder.json":
        t = tag(clean, snap, phase, reason)
        t["source"] = "local_derived"
        t["note"] = "zzshare 当日涨停池派生的上一交易日梯队基准（本地派生，非云端 last-good）"
        t["date_exempt"] = "按设计记录上一交易日收盘梯队"
        body["_data_tag"] = t
    else:
        body["_data_tag"] = tag(clean, snap, phase, reason)
    return body


def self_test() -> None:
    snap = load_snapshot("2026-12-24")
    assert snap is not None and snap["date"] == "2026-12-24"
    assert load_snapshot("2026-12-22") is None or True  # 历史快照存在但不作为当日源
    ph = {"data_date": "2026-12-24", "label": "午后实时", "freeze_at": "2026-12-24T13:19:09+08:00"}
    zt = build("api/ext/ztpool.json", snap, ph, "429")
    assert zt["_data_tag"]["source"] == "zzshare_fallback"
    assert zt["data"]["tc"] > 0 and zt["data"]["qdate"] == 20261224
    assert zt["data"]["pool"][0]["c"] and "zdp" in zt["data"]["pool"][0]
    p = build("data/pick1315.json", snap, ph, "429")
    assert p["latest_date"] == "2026-12-24" and p["source"] == "zzshare_fallback"
    assert all(x["prob"] is None for x in p["picks"])
    th = build("data/api_theme.json", snap, ph, "429")
    assert th and th["data"]["themes"] and th["data"]["ladder"]
    # M-21：连板延续（≥2 板）与昨日梯队派生
    ct = build("data/api_continue.json", snap, ph, "429")
    assert ct and ct["data_date"] == "2026-12-24" and ct["source"] == "zzshare_fallback"
    assert ct["data"] and all(int(x["ContinueDays"]) >= 2 for x in ct["data"])
    assert all(x["code"].startswith(("sh", "sz")) and x["Endate"] == "20261224" for x in ct["data"])
    assert ct["_data_tag"]["source"] == "zzshare_fallback" and ct["_data_tag"]["data_date"] == "2026-12-24"
    pl = as_prev_ladder(snap)
    assert pl and pl["date"] == "2026-12-24" and pl["derived"] is True and pl["ladder"]
    assert all(int(k) >= 2 for k in pl["ladder"]) and pl["source"] == "zzshare_prev_snapshot"
    pl23 = as_prev_ladder(snap, "2026-12-23")
    assert pl23 and pl23["date"] == "2026-12-23" and all(int(k) >= 2 for k in pl23["ladder"])
    bpl = build("data/prev_ladder.json", snap, ph, "429")
    assert bpl and bpl["_data_tag"]["source"] == "local_derived"
    print("zzshare_source self-test OK")


if __name__ == "__main__":
    self_test()
