#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""全平台个股「AI 自定义最佳交易时机」标签（旁路研究层，不进入线上选池与概率）。

v47 起不再使用固定四状态（今日买入/明日买入/明日卖出/继续持有）：
  - 标签体系由 AI 按当日真实落盘数据与当前交易时段**自行自定义**
    （分类名 name、badge 短时机 short、时间窗 window、方向 action、配色 tone、全A归类规则 rules）；
  - 重点候选逐只由 AI 判断「什么时候交易最好」，落盘 data/ai_sim_plan.json；
  - 其余全 A 个股按 AI 给出的 rules 映射到同一套自定义标签，8 平台标识同步切换；
  - 平台变动、时段跨界或上游信号变化即重新生成计划并重建标签，绝不沿用旧判断。

严格边界：
  - 全部依据来自当日真实落盘信号与现有日K四因子分位，不臆造概率、收益、仓位与买卖指令；
  - 核心模型、四因子、每日五股、49 份定格哈希、42/42 镜像与线上概率一律不动。
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
OUT = os.path.join(DATA_DIR, "ai_sim_tags.json")
SNAP = os.path.join(BASE_DIR, "snapshot")
MIRROR = os.path.join(SNAP, "mirror")
TZ8 = dt.timezone(dt.timedelta(hours=8))

sys.path.insert(0, BASE_DIR)
import engine.atomic_io as aio
import engine.daily_cycle as dc
import engine.ref_kline as ref_kline
import engine.ai_sim_llm as ai_llm

_LOCK = threading.Lock()
_LAST_TICK = 0.0
_LAST_SIG = ""
_CACHE: Optional[Dict[str, Any]] = None

MAX_PLAN_PICKS = 56          # 逐只交给 AI 研判的重点候选上限（其余按 AI 自定义 rules 归类）
SIGNAL_FILES = (
    "snapshot/cache/ref_kline_cache.json",
    "snapshot/mirror/data/top5_log.json",
    "snapshot/autogen/pick945.json",
    "snapshot/autogen/pick1315.json",
    "snapshot/autogen/pick945_validation.json",
    "snapshot/autogen/pick1315_validation.json",
    "snapshot/mirror/data/pick945.json",
    "snapshot/mirror/data/pick1315.json",
    "snapshot/live/premarket_review.json",
    "data/premarket_review.json",
    "data/pick945.json",
    "data/pick1315.json",
    "data/ai_forecast.json",
    "data/alpha_shadow.json",
    "data/event_risk.json",
    "data/pattern_scan.json",
    "data/enhance_comp_llm.json",
    "snapshot/mirror/api/ext_ztpool.json",
)


# 盘中高频派生/定格快照文件：只按「日期 + 核心名单代码集合」取稳定指纹，
# 忽略报价/统计/时间戳等高频变化字段，避免 AI 全量 4439 只标签反复进入 pending/重算造成页面闪烁。
STABLE_FILES = frozenset({
    "snapshot/autogen/pick945.json",
    "snapshot/autogen/pick1315.json",
    "snapshot/autogen/pick945_validation.json",
    "snapshot/autogen/pick1315_validation.json",
    "snapshot/mirror/data/pick945.json",
    "snapshot/mirror/data/pick1315.json",
    "snapshot/live/premarket_review.json",
    "data/premarket_review.json",
    "data/pick945.json",
    "data/pick1315.json",
    "data/ai_forecast.json",
    "data/alpha_shadow.json",
    "data/event_risk.json",
    "data/pattern_scan.json",
    "data/enhance_comp_llm.json",
    "snapshot/mirror/api/ext_ztpool.json",
})
# 盘中名单持续增减的研究派生层：仅按交易日取指纹（变化只影响本平台，不触发全量 AI 标签重算）
DATE_ONLY_FILES = frozenset({
    "data/alpha_shadow.json",
    "data/event_risk.json",
    "data/pattern_scan.json",
    "data/enhance_comp_llm.json",
    "snapshot/mirror/api/ext_ztpool.json",
})


def _stable_sig(rel: str) -> str:
    """高频盘中派生文件的稳定指纹：日期（+ 核心名单代码集合）。"""
    d = _readj(os.path.join(BASE_DIR, rel))
    if not isinstance(d, dict):
        return _file_sig(rel)
    inner = d.get("data") if isinstance(d.get("data"), dict) else {}
    day = str(d.get("date") or d.get("data_date") or d.get("latest_date")
              or inner.get("qdate") or "")[:10]
    if rel in DATE_ONLY_FILES:
        return rel + ":stable_day:" + hashlib.sha256(day.encode("utf-8")).hexdigest()[:16]
    codes: set = set()

    def collect(v: Any) -> None:
        if isinstance(v, str):
            c = _code6(v)
            if c:
                codes.add(c)
        elif isinstance(v, dict):
            for k in ("code", "symbol", "c", "s"):
                if k in v:
                    collect(v[k])
        elif isinstance(v, list):
            for x in v:
                collect(x)

    for key in ("holds", "watch", "risks", "start_parallel_bull", "picks",
                "candidates", "reviews", "items", "shortlist", "data"):
        if key in d:
            collect(d[key])
    raw = day + "|" + ",".join(sorted(codes))
    return rel + ":stable:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def _bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def _code6(s: Any) -> str:
    return "".join(ch for ch in str(s or "") if ch.isdigit())[-6:]


def _readj(path: str) -> Optional[Dict[str, Any]]:
    try:
        if not os.path.isfile(path):
            return None
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _session(now: dt.datetime) -> Dict[str, Any]:
    """交易时段：与 server.market_phase / 前端 marketPhase() 逐段同口径。"""
    hm = now.hour * 60 + now.minute
    t = now.date().isoformat()
    if not dc.is_trading_day(t):
        pid, label, tradable, nxt = "closed", "休市", False, "下一交易日 09:30 开盘"
    elif hm < 9 * 60 + 15:
        pid, label, tradable, nxt = "pre", "盘前", False, t + " 09:15 集合竞价后"
    elif hm < 9 * 60 + 25:
        pid, label, tradable, nxt = "auction", "集合竞价", False, t + " 09:30 开盘"
    elif hm < 9 * 60 + 30:
        pid, label, tradable, nxt = "preopen", "开盘静默", False, t + " 09:30 开盘"
    elif hm < 11 * 60 + 30:
        pid, label, tradable, nxt = "am", "早盘实时", True, t + " 11:30 上午定格"
    elif hm < 13 * 60:
        pid, label, tradable, nxt = "lunch", "午间休市", False, t + " 13:00 午后开盘"
    elif hm < 14 * 60 + 57:
        pid, label, tradable, nxt = "pm", "午后实时", True, t + " 15:10 收盘定格完成"
    elif hm < 15 * 60:
        pid, label, tradable, nxt = "close_auction", "收盘集合竞价", False, t + " 15:00 收盘"
    elif hm < 15 * 60 + 10:
        pid, label, tradable, nxt = "settle", "收盘结算", False, t + " 15:10 收盘定格完成"
    else:
        pid, label, tradable = "close", "收盘定格", False
        nd = (now + dt.timedelta(days=1)).date().isoformat()
        for step in range(1, 8):
            cand = (now.date() + dt.timedelta(days=step)).isoformat()
            if dc.is_trading_day(cand):
                nd = cand
                break
        nxt = "%s 09:30 开盘（下一交易日）" % nd
    return {"id": pid, "label": label, "tradable": tradable, "next_update": nxt}


def _stage(now: dt.datetime) -> str:
    return _session(now)["label"]


def _expected_day(now: dt.datetime) -> str:
    """与 open_check / server.market_phase 同口径：09:30 起应展示交易日即当日。"""
    return now.date().isoformat()


def _next_trading_day(now: dt.datetime) -> str:
    d = now.date()
    for step in range(1, 12):
        cand = d + dt.timedelta(days=step)
        if dc.is_trading_day(cand.isoformat()):
            return cand.isoformat()
    return (d + dt.timedelta(days=1)).isoformat()


def _calendar(now: dt.datetime) -> Dict[str, Any]:
    """把当日日期、时钟、开休盘与下一可下单窗口明确交给 AI，避免笼统「次日」。"""
    sess = _session(now)
    day = _expected_day(now)
    trading = dc.is_trading_day(day)
    pid = sess["id"]
    if trading and pid in ("pre", "auction", "preopen", "am"):
        window_date, next_window = day, day + " 09:30-11:30"
    elif trading and pid in ("lunch", "pm"):
        window_date, next_window = day, day + " 13:00-14:57"
    else:
        window_date, next_window = _next_trading_day(now), _next_trading_day(now) + " 09:30-11:30"
    return {
        "date": day, "clock": now.strftime("%H:%M"),
        "is_trading_day": trading, "tradable": sess["tradable"],
        "session_id": pid, "session_label": sess["label"],
        "window_date": window_date, "next_trading_day": _next_trading_day(now),
        "next_tradable_window": next_window, "next_update": sess["next_update"],
        "tradable_windows": ([day + " 09:30-11:30", day + " 13:00-14:57"] if trading else []),
    }


def _context(now: dt.datetime, day: str, sess: Dict[str, Any], carried: int = 0,
             ai_view: str = "") -> Dict[str, Any]:
    """语境由 AI 模拟层按「当日交易日 + 开休盘时段 + AI 自定义时机」自行判定。"""
    pid, tradable = sess["id"], sess["tradable"]
    cal = _calendar(now)
    prefix = "%s · %s（%s） · " % (day, sess["label"], "可下单" if tradable else "不可下单")
    if not dc.is_trading_day(day):
        mode, headline = "non_trading_day", prefix + "非交易日 · 不生成当日模拟交易判断，旧标签已清空"
    elif tradable:
        mode = "intraday_live"
        headline = prefix + "开盘可下单，AI 自定义时机标签按当前时间窗生效"
    elif pid in ("pre", "auction", "preopen"):
        mode = "pre_open"
        headline = prefix + "尚未开盘，AI 买点窗口统一指向 " + cal["next_tradable_window"] + " 之后"
    elif pid == "lunch":
        mode = "lunch_break"
        headline = prefix + "暂停当日买点，AI 时机窗口顺延至 " + cal["next_tradable_window"]
    elif pid in ("close_auction", "settle"):
        mode = "closing"
        headline = prefix + "当日可下单窗口已关闭，AI 买点窗口顺延至 " + cal["next_tradable_window"]
    else:
        mode = "after_close"
        headline = prefix + "今日已休盘，AI 自定义买点窗口统一指向 " + cal["next_tradable_window"]
    if ai_view:
        headline += "｜" + ai_view
    return {
        "mode": mode, "day": day, "session": sess, "calendar": cal,
        "headline": headline,
        "today_effective": bool(tradable and dc.is_trading_day(day)),
        "carried_today": carried,
        "carry_note": ("非可下单时段 · 顺延至 " + cal["next_tradable_window"] + "，涉及 %d 只" % carried) if carried else "",
        "next_update": sess["next_update"],
        "generated_at": now.isoformat(timespec="seconds"),
    }


def _file_sig(rel: str, max_hash_bytes: int = 20 * 1024 * 1024) -> str:
    """小文件按内容哈希，避免同内容重写（如 open_check 守护刷新）造成签名抖动。"""
    p = os.path.join(BASE_DIR, rel)
    try:
        st = os.stat(p)
        if st.st_size <= max_hash_bytes:
            with open(p, "rb") as f:
                h = hashlib.sha256(f.read()).hexdigest()[:16]
            return "%s:%d:%s" % (rel, st.st_size, h)
        return "%s:%d:%d" % (rel, st.st_mtime_ns, st.st_size)
    except OSError:
        return rel + ":none"


def upstream_sig(now: Optional[dt.datetime] = None) -> str:
    """上游信号 + 交易日 + 开休盘时段签名（AI 计划的 input_sig，不含计划自身指纹）。"""
    n = now or _bj_now()
    sess = _session(n)
    parts = ["day:" + _expected_day(n), "stage:" + sess["label"],
             "session:" + sess["id"], "tradable:" + ("1" if sess["tradable"] else "0")]
    for rel in SIGNAL_FILES:
        parts.append(_stable_sig(rel) if rel in STABLE_FILES else _file_sig(rel))
    return "|".join(parts)


def _sig(now: Optional[dt.datetime] = None) -> str:
    """标签签名 = 上游签名 + AI 计划文件指纹；任一真实变化即视为需重算。"""
    base = upstream_sig(now)
    plan_part = _file_sig("data/ai_sim_plan.json")
    return base + "|" + ("plan:" + plan_part.split(":", 1)[-1] if plan_part.endswith(":none") is False else "plan:none")


def _latest_top5(day: str) -> Tuple[List[str], str]:
    d = _readj(os.path.join(MIRROR, "data", "top5_log.json")) or {}
    preds = d.get("predictions") or []
    if not preds:
        return [], ""
    p = preds[-1]
    td = str(p.get("target_date") or "")[:10]
    if td != day:
        return [], td
    picks = p.get("picks") or p.get("picks_main") or []
    return [_code6((x or {}).get("code")) for x in picks if _code6((x or {}).get("code"))], td


def _picks_of(rel: str, day: str) -> List[str]:
    d = _readj(os.path.join(BASE_DIR, rel)) or {}
    if str(d.get("latest_date") or d.get("date") or "")[:10] != day:
        return []
    return [_code6((x or {}).get("code")) for x in (d.get("picks") or [])
            if _code6((x or {}).get("code"))]


def _collect(day: str) -> Dict[str, Any]:
    """只读聚合当日真实信号，来源逐项可核对。"""
    out: Dict[str, Any] = {
        "today": {}, "tomorrow": {}, "sell": {}, "core": set(),
        "top5": [], "forecast": [], "p945": [], "p1315": [],
        "shadow_holds": [], "shadow_watch": [], "risk_high": [], "accel": [],
    }
    day8 = day.replace("-", "")

    top5, _ = _latest_top5(day)
    out["top5"] = top5
    for c in top5:
        out["core"].add(c)
        out["tomorrow"].setdefault(c, []).append("每日五股·次日开盘买→次日收盘核验")
        out["today"].setdefault(c, []).append("每日五股·当日定格")

    fc = _readj(os.path.join(DATA_DIR, "ai_forecast.json")) or {}
    if str(fc.get("date") or "")[:10] == day:
        for x in (fc.get("candidates") or []):
            c = _code6((x or {}).get("code"))
            if c:
                out["forecast"].append(c)
                out["core"].add(c)
                out["tomorrow"].setdefault(c, []).append("AI 预测次日候选（投研复核）")

    p945 = _picks_of("snapshot/autogen/pick945.json", day) or _picks_of("snapshot/mirror/data/pick945.json", day)
    p1315 = _picks_of("snapshot/autogen/pick1315.json", day) or _picks_of("snapshot/mirror/data/pick1315.json", day)
    out["p945"], out["p1315"] = p945, p1315
    for c in p945:
        out["core"].add(c)
        out["today"].setdefault(c, []).append("09:45 盘前精选定格")
    for c in p1315:
        out["core"].add(c)
        out["today"].setdefault(c, []).append("13:15 午后精选定格")

    sh = _readj(os.path.join(DATA_DIR, "alpha_shadow.json")) or {}
    if str(sh.get("date") or "")[:10] == day or str(sh.get("date") or "").replace("-", "") == day8:
        holds = [_code6((x or {}).get("code")) for x in (sh.get("holds") or [])]
        watch = [_code6((x or {}).get("code")) for x in (sh.get("watch") or [])]
        out["shadow_holds"], out["shadow_watch"] = holds, watch
        for c in holds:
            out["core"].add(c)
            out["today"].setdefault(c, []).append("04 当日影子层持仓观察")
        for c in watch:
            out["tomorrow"].setdefault(c, []).append("04 当日影子层观察池")

    ev = _readj(os.path.join(DATA_DIR, "event_risk.json")) or {}
    if str(ev.get("date") or "")[:10] == day:
        high = [_code6((x or {}).get("code")) for x in (ev.get("risks") or [])
                if str((x or {}).get("level") or "") == "high"]
        out["risk_high"] = high
        for c in high:
            out["sell"].setdefault(c, []).append("06 事件判读高风险")

    ps = _readj(os.path.join(DATA_DIR, "pattern_scan.json")) or {}
    if not ps.get("stale") and str(ps.get("date") or "")[:10] == day:
        accel = [_code6((x or {}).get("code")) for x in (ps.get("acceleration_exclude") or [])]
        out["accel"] = accel
        for c in accel:
            out["sell"].setdefault(c, []).append("日K形态·高乖离加速段排除")
    return out


def _base_market_stats(scores: Dict[str, Dict[str, Any]], cache: Dict[str, Any]) -> Dict[str, Any]:
    vals = [float(x.get("base_pct") or 0.0) for x in scores.values()]
    svals = sorted(float(x.get("score_raw") or 0.0) for x in scores.values())
    n = len(vals) or 1
    def pct(arr: List[float], q: float) -> float:
        return round(arr[min(len(arr) - 1, int(len(arr) * q))], 4) if arr else 0.0
    return {
        "universe": len(scores),
        "cache_symbols": len(cache.get("symbols") or {}),
        "up_pct": round(100.0 * sum(1 for v in vals if v > 0) / n, 1),
        "down_pct": round(100.0 * sum(1 for v in vals if v < 0) / n, 1),
        "big_drop_count": sum(1 for v in vals if v <= -7.0),
        "big_rise_count": sum(1 for v in vals if v >= 7.0),
        "score_p50": pct(svals, 0.50),
        "score_p995": pct(svals, 0.995),
    }


def plan_payload(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """构造给 AI 的当日结构化输入（只含真实落盘数据，不臆造任何新闻与概率）。"""
    n = now or _bj_now()
    day = _expected_day(n)
    sess = _session(n)
    cache = ref_kline.load_cache() or {}
    scores = ref_kline.universe_scores(day) or {}
    sigs = _collect(day)
    ordered = sorted(scores.items(), key=lambda kv: (-kv[1].get("score_raw", 0), kv[0]))
    top_n = max(1, int(len(ordered) * 0.005))
    top_factor = [s[2:] for s, _ in ordered[:top_n]]

    # 逐只研判优先级：核心名单 → 今日/明日信号 → 卖出信号 → 四因子前 0.5%
    reason: Dict[str, List[str]] = {}
    def add(c: str, tag: str) -> None:
        if c and len(c) == 6:
            reason.setdefault(c, []).append(tag)
    for c in sigs["core"]:
        add(c, "核心名单")
    for c, why in sigs["today"].items():
        add(c, "当日重点：" + "；".join(why[:2]))
    for c, why in sigs["tomorrow"].items():
        add(c, "次日观察：" + "；".join(why[:2]))
    for c, why in sigs["sell"].items():
        add(c, "风险/规避：" + "；".join(why[:2]))
    for c in top_factor:
        add(c, "四因子前0.5%")

    syms = cache.get("symbols") or {}
    prio = lambda c: (0 if c in sigs["core"] else 1 if c in sigs["today"]
                      else 2 if c in sigs["tomorrow"] else 3 if c in sigs["sell"] else 4)
    codes = sorted(reason.keys(), key=lambda c: (prio(c), c))[:MAX_PLAN_PICKS]
    candidates = []
    for c in codes:
        sym = next((s for s in syms if (s[2:] if len(s) > 2 and s[:2] in ("sh", "sz", "bj") else _code6(s)) == c), None)
        sc = scores.get(sym, {}) if sym else {}
        candidates.append({
            "code": c,
            "core": c in sigs["core"],
            "signals": list(dict.fromkeys(reason.get(c) or []))[:3],
            "f": {
                "mom5": sc.get("mom5"), "mom20": sc.get("mom20"),
                "vr": sc.get("vr"), "amp": sc.get("amp"),
                "score_raw": sc.get("score_raw"),
                "base_pct": round(float(sc.get("base_pct") or 0.0), 2) if sc else None,
            },
        })
    usig = upstream_sig(n)
    return {
        "date": day, "phase": sess["label"], "session": sess, "sig": usig,
        "calendar": _calendar(n),
        "input_sig": usig[:300] + ("|picks:%d" % len(candidates)),
        "market": _base_market_stats(scores, cache),
        "factor_top_n": top_n,
        "signal_summary": {
            "core": len(sigs["core"]), "today": len(sigs["today"]),
            "tomorrow": len(sigs["tomorrow"]), "sell": len(sigs["sell"]),
            "pick945": sigs["p945"], "pick1315": sigs["p1315"],
            "top5": sigs["top5"], "ai_forecast": sigs["forecast"],
            "alpha_holds": sigs["shadow_holds"], "alpha_watch": sigs["shadow_watch"],
            "event_high": sigs["risk_high"], "pattern_accel_count": len(sigs["accel"]),
        },
        "candidates": candidates,
    }


def _ensure_plan(now: Optional[dt.datetime] = None, force: bool = False) -> Optional[Dict[str, Any]]:
    payload = plan_payload(now)
    plan = ai_llm.load()
    if ai_llm.fresh(plan, payload):
        return plan
    ai_llm.ensure_async(lambda: payload, force=force)
    return None


def _empty(want: str, reason: str, sess: Optional[Dict[str, Any]] = None,
           now: Optional[dt.datetime] = None, plan: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    n = now or _bj_now()
    s = sess or _session(n)
    return {"schema": "ai_sim_tags/v2", "ok": True, "date": want, "stale": True, "count": 0,
            "phase": s.get("label", ""), "session": s,
            "context": _context(n, want, s, 0, (plan or {}).get("market_view", "")),
            "labels": (plan or {}).get("labels", []), "groups": [], "tags": {},
            "summary": {}, "focus_today": [], "focus_tomorrow": [], "avoid_tomorrow": [],
            "reason": reason, "ai_meta": {"source": "pending"}}


def build(now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """按 AI 自定义标签体系全 A 逐只生成，原子落盘；计划未就绪不沿用旧标签。"""
    global _LAST_SIG, _CACHE
    n = now or _bj_now()
    day = _expected_day(n)
    sess = _session(n)
    phase = sess["label"]
    sig = _sig(n)
    if not dc.is_trading_day(day) or sess["id"] in ("pre", "auction", "preopen"):
        reason = "non_trading_day" if not dc.is_trading_day(day) else "before_open"
        doc = {"schema": "ai_sim_tags/v2", "ok": True, "date": day, "stale": True,
               "reason": reason, "phase": phase, "session": sess,
               "context": _context(n, day, sess, 0),
               "sig": "", "count": 0, "tags": {}, "summary": {}, "labels": [], "groups": [],
               "generated_at": n.isoformat(timespec="seconds"),
               "note": "非交易日或开盘前不生成当日模拟交易标签，禁止旧判断提前生效"}
        aio.atomic_write_json(OUT, doc)
        _CACHE, _LAST_SIG = doc, ""
        return doc

    with _LOCK:
        if not force and sig == _LAST_SIG and _CACHE is not None \
                and _CACHE.get("date") == day and _CACHE.get("phase") == phase:
            return _CACHE
        if not force:
            disk = _readj(OUT)
            if disk and disk.get("date") == day and disk.get("phase") == phase \
                    and disk.get("sig") == sig and not disk.get("stale"):
                _CACHE, _LAST_SIG = disk, sig
                return disk

        payload = plan_payload(n)
        plan = ai_llm.load()
        if not ai_llm.fresh(plan, payload):
            ai_llm.ensure_async(lambda: payload, force=force)
            doc = _empty(day, "ai_plan_pending", sess, n, plan)
            doc["sig"] = sig
            aio.atomic_write_json(OUT, doc)
            _CACHE, _LAST_SIG = doc, ""
            return doc

        labels = plan["labels"]
        by_k = {x["k"]: x for x in labels}
        rules = plan["rules"]
        picks = plan.get("picks") or {}

        cache = ref_kline.load_cache()
        scores = ref_kline.universe_scores(day)
        if not cache or not scores:
            return {"ok": False, "date": day, "stale": True, "reason": "kline_missing",
                    "count": 0, "tags": {}, "summary": {}, "labels": labels, "groups": []}

        sigs = _collect(day)
        syms = cache.get("symbols") or {}
        ordered = sorted(scores.items(), key=lambda kv: (-kv[1].get("score_raw", 0), kv[0]))
        top_n = max(1, int(len(ordered) * 0.005))
        top_factor = [s[2:] for s, _ in ordered[:top_n]]
        top_set = set(top_factor)
        tradable = sess["tradable"]
        core = sigs["core"]
        default_k = rules.get("default", labels[-1]["k"])
        fallback_buy = next((x["k"] for x in labels if x["action"] == "buy"), default_k)

        summary = {x["k"]: 0 for x in labels}
        summary["risk_flagged"] = 0
        summary["carried_today"] = 0
        member: Dict[str, List[str]] = {x["k"]: [] for x in labels}

        def rule_for(c6: str, src_keys: List[str]) -> str:
            p = picks.get(c6)
            if p and p.get("k") in by_k:
                return p["k"]
            for sk in src_keys:
                k = rules.get(sk)
                if k in by_k:
                    return k
            return default_k

        def decide(c6: str, sc: Dict[str, Any], has_factor: bool = True) -> Dict[str, Any]:
            """AI 自定义标签映射：AI 逐只判断优先，其余按 AI 自定义 rules 归类。"""
            base = float(sc.get("base_pct") or 0.0)
            sell_why = list(sigs["sell"].get(c6) or [])
            if has_factor and base <= -7.0 and float(sc.get("score_raw") or 0.5) < 0.5:
                sell_why.append("当日大跌且四因子走弱")
            warn = ""
            if sell_why and c6 in core:
                warn = "⚠ " + "；".join(dict.fromkeys(sell_why))[:60]
                sell_why = []
            if warn:
                summary["risk_flagged"] += 1

            src: List[str] = []
            evidence: List[str] = []
            if sell_why:
                src.append("event_high" if any("事件" in w for w in sell_why) else "pattern_accel")
                evidence.extend(sell_why)
            tdy = list(sigs["today"].get(c6) or [])
            tmr = list(sigs["tomorrow"].get(c6) or [])
            if c6 in sigs["p945"]:
                src.append("pick945")
            if c6 in sigs["p1315"]:
                src.append("pick1315")
            if c6 in top_set:
                src.append("four_factor")
                tmr.append("四因子综合分全A前0.5%")
            if c6 in sigs["top5"]:
                src.append("top5")
            if c6 in sigs["forecast"]:
                src.append("ai_forecast")
            if c6 in sigs["shadow_holds"]:
                src.append("alpha_holds")
            if c6 in sigs["shadow_watch"]:
                src.append("alpha_watch")
            if not sell_why and tdy:
                src.append("pick945" if c6 in sigs["p945"] else "pick1315" if c6 in sigs["p1315"] else "alpha_holds")
            evidence = list(dict.fromkeys(evidence + tdy + tmr))

            k = rule_for(c6, src)
            lab = by_k[k]
            p = picks.get(c6) or {}
            ai_flagged = bool(p.get("ai"))
            window = p.get("window") or lab["window"] or ("下一可下单时段" if not tradable else "当前可下单时段")
            fallback_why = ("；".join(evidence)[:90] if evidence
                            else ("无当日重点信号 · " + (lab.get("rule") or lab["name"])))
            why = p.get("why") or fallback_why
            if not tradable and lab["action"] == "buy" and ai_flagged:
                summary["carried_today"] += 1
            if warn and warn not in why:
                why = (why + "（" + warn + "）")[:160]
            title = "最佳时机：" + window + "；依据：" + why
            entry = {
                "s": k, "l": lab["short"], "name": lab["name"], "a": lab["action"],
                "tone": lab["tone"], "window": window, "why": title, "raw_why": why,
                "pri": {"buy": 1, "sell": 2, "wait": 3}[lab["action"]],
                "ai": ai_flagged,
                "f": {"mom5": sc.get("mom5"), "mom20": sc.get("mom20"),
                      "vr": sc.get("vr"), "amp": sc.get("amp"),
                      "score_raw": sc.get("score_raw"),
                      "base_pct": round(base, 2) if has_factor else None},
            }
            if warn:
                entry["warn"] = warn
            summary[k] += 1
            if ai_flagged or sell_why or tdy or tmr or c6 in top_set or c6 in core:
                if len(member[k]) < 400:
                    member[k].append(c6)
            return entry

        tags: Dict[str, Dict[str, Any]] = {}
        for sym, _ent in syms.items():
            c6 = sym[2:] if len(sym) > 2 and sym[:2] in ("sh", "sz", "bj") else _code6(sym)
            if len(c6) != 6:
                continue
            tags[c6] = decide(c6, scores.get(sym, {}), True)

        # 平台各板块选出的个股全量补齐：日K未覆盖的科创板/涨停池/互补研判票同样按 AI 自定义标签标注
        extra = set(core) | set(sigs["today"]) | set(sigs["tomorrow"]) | set(sigs["sell"]) | set(picks.keys())
        comp = _readj(os.path.join(DATA_DIR, "enhance_comp_llm.json")) or {}
        revs = comp.get("reviews") or {}
        if isinstance(revs, dict):
            revs = revs.get("reviews") or []
        for x in revs:
            c = _code6(x if isinstance(x, str) else ((x or {}).get("code")))
            if len(c) == 6:
                extra.add(c)
        zt = _readj(os.path.join(MIRROR, "api", "ext_ztpool.json")) or {}
        for x in ((zt.get("data") or {}).get("pool") or []):
            c = _code6(x if isinstance(x, str) else ((x or {}).get("c") or (x or {}).get("code")))
            if len(c) == 6:
                extra.add(c)
        # 主题梯队展示池（科创/北交所等日K未覆盖个股）同样补齐标签，避免前端槽位空白
        import re as _re
        for _tp in (os.path.join(MIRROR, "data", "api_theme.json"),
                    os.path.join(BASE_DIR, "snapshot", "data", "api_theme.json")):
            try:
                with open(_tp, encoding="utf-8") as _fh:
                    _txt = _fh.read()
                for _m in _re.finditer(r'"(?:code|c)"\s*:\s*"?((?:sh|sz|bj)?\d{6})', _txt):
                    _c = _code6(_m.group(1))
                    if len(_c) == 6:
                        extra.add(_c)
            except OSError:
                pass
        for c6 in sorted(extra - set(tags.keys())):
            e = decide(c6, {}, False)
            e["why"] = (e["why"] + "；日K四因子样本未覆盖，仅按当日落盘信号标注")[:190]
            tags[c6] = e

        groups = []
        for x in labels:
            k = x["k"]
            groups.append({
                "k": k, "name": x["name"], "short": x["short"], "window": x["window"],
                "action": x["action"], "tone": x["tone"], "rule": x["rule"],
                "count": summary.get(k, 0), "codes": member.get(k, []),
            })
        groups.sort(key=lambda g: ({"buy": 0, "sell": 1, "wait": 2}.get(g["action"], 3), -g["count"]))

        def by_action(act: str) -> List[str]:
            out_c: List[str] = []
            for g in groups:
                if g["action"] == act:
                    out_c.extend(g["codes"])
            return out_c[:300]

        doc = {
            "schema": "ai_sim_tags/v2", "ok": True, "date": day, "stale": False,
            "phase": phase, "session": sess, "sig": sig, "count": len(tags), "summary": summary,
            "context": _context(n, day, sess, summary.get("carried_today", 0), plan.get("market_view", "")),
            "labels": labels, "rules": rules, "groups": groups,
            "focus_today": by_action("buy"), "focus_tomorrow": by_action("buy"),
            "avoid_tomorrow": by_action("sell"),
            "sources": {
                "top5": sigs["top5"], "ai_forecast": sigs["forecast"],
                "pick945": sigs["p945"], "pick1315": sigs["p1315"],
                "alpha_holds": sigs["shadow_holds"], "alpha_watch": sigs["shadow_watch"],
                "event_high": sigs["risk_high"], "pattern_accel": sigs["accel"],
                "factor_top_n": top_n,
            },
            "ai_meta": {
                "source": "local_llm_custom", "model": plan.get("model", ""),
                "key_role": plan.get("key_role", ""), "generated_at": plan.get("generated_at", ""),
                "market_view": plan.get("market_view", ""),
                "plan_sig": plan.get("sig", ""), "picks_count": len(picks),
                "coverage": plan.get("coverage", 0),
            },
            "tags": tags,
            "generated_at": n.isoformat(timespec="seconds"),
            "note": ("AI 自定义最佳交易时机标签（不再使用固定四状态）· 重点候选由 AI 逐只研判、"
                     "其余全A按 AI 自定义 rules 同步归类；「什么时候交易最好」随当日日期、开休盘时段与"
                     "上游落盘信号自动重算，非可下单时段买点窗口顺延；仅作观察时间窗研究，不自动交易、"
                     "不产生新概率与收益、不构成投资建议；核心模型/四因子/每日五股/定格档案均未改动"),
            "bypass_only": True, "model_unchanged": True,
        }
        aio.atomic_write_json(OUT, doc)
        _CACHE, _LAST_SIG = doc, sig
        return doc


def load(day: Optional[str] = None, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """读取标签并做当日 + 开休盘时段 + 上游签名三重硬校验；任一不符一律清空并置 stale。"""
    n = now or _bj_now()
    want = day or _expected_day(n)
    sess = _session(n)
    if not dc.is_trading_day(want):
        return _empty(want, "non_trading_day", sess, n)
    if sess["id"] in ("pre", "auction", "preopen"):
        return _empty(want, "before_open", sess, n)
    d = _readj(OUT)
    if not d or d.get("date") != want or d.get("stale"):
        return _empty(want, "stale_or_missing", sess, n)
    if d.get("phase") != sess["label"] or (d.get("session") or {}).get("id") != sess["id"]:
        return _empty(want, "phase_mismatch", sess, n)
    if d.get("sig") != _sig(n):
        return _empty(want, "signal_changed", sess, n)
    return d


def tick(now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """20s 守护循环 / API 请求内调用：上游或阶段一变即触发 AI 重算，绝不沿用旧判断。"""
    global _LAST_TICK
    n = now or _bj_now()
    day = _expected_day(n)
    stage = _stage(n)
    hm = n.hour * 60 + n.minute
    sig = _sig(n)
    try:
        if not dc.is_trading_day(day) or hm < 9 * 60 + 30:
            disk = _readj(OUT)
            if force or not disk or disk.get("date") != day or disk.get("phase") != stage \
                    or not disk.get("stale"):
                build(now=n, force=True)
            return {"status": "not_due", "date": day}
        _ensure_plan(n, force=force)
        disk = _readj(OUT)
        need = (force or sig != _LAST_SIG or _CACHE is None or not disk
                or disk.get("date") != day or disk.get("phase") != stage
                or disk.get("sig") != sig or disk.get("stale"))
        if not need:
            _LAST_TICK = time.time()
            return {"status": "fresh", "date": day, "phase": stage, "count": disk.get("count")}
        doc = build(now=n, force=True)
        _LAST_TICK = time.time()
        return {"status": "ok", "date": doc.get("date"), "phase": doc.get("phase"),
                "count": doc.get("count"), "summary": doc.get("summary"),
                "reason": doc.get("reason", "")}
    except Exception as e:
        return {"status": "error", "error": "%s: %s" % (type(e).__name__, str(e)[:120])}


def self_test() -> None:
    d = load()
    assert d["ok"] and isinstance(d.get("tags"), dict)
    keys = {v.get("s") for v in d["tags"].values()}
    labels = {x["k"] for x in (d.get("labels") or [])}
    if labels:
        assert keys <= labels, "tag key not in AI-defined labels"
    assert _code6("sh600000") == "600000" and _code6(600000) == "600000"
    stale = load("2020-01-01")
    assert stale["stale"] and not stale["tags"]
    print("ai_sim_tag self-test OK: ai_labels=%s" % sorted(labels))


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        self_test()
    else:
        r = build(force=("--force" in sys.argv))
        print(json.dumps({k: r.get(k) for k in ("ok", "date", "phase", "stale", "reason", "count", "summary", "generated_at")},
                         ensure_ascii=False, indent=2))
