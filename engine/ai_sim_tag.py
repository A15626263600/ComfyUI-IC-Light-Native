#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""全平台个股「AI 模拟交易状态」标签（旁路研究层，不进入线上选池与概率）。

三动作四状态：
  - today_buy     今日买入   —— 仅在当日**开盘可交易时段**（09:30–11:30 / 13:00–14:57）生效；
                               当日重点观察（09:45 / 13:15 / 每日五股 / 04 持仓）
  - tomorrow_buy  明日买入   —— 次日重点观察（AI 预测候选 / 每日五股次日验证 / 04 观察池 / 四因子前 0.5%，
                               以及盘前/午休/收盘等非可交易时段由「今日买入」顺延的观察信号）
  - tomorrow_sell 明日卖出   —— 次日规避或离场（06 高风险 / 日K加速段排除 / 大跌破位）
  - hold          继续持有   —— 中性维持观察，不新增买卖动作

交易日与开休盘口径：
  - 与 server.market_phase / 前端 marketPhase() 完全同口径的 10 段交易时段；
  - 非交易日、盘前或 09:30 前主动 stale=true 清空，禁止旧判断跨日沿用；
  - 午休 / 集合竞价 / 收盘结算 / 收盘定格一律不输出「今日买入」，今日信号自动顺延到「明日买入」并留痕；
  - 时段、日期或上游落盘签名任一变化即同步重建，前端 20s 轮询 + 时段切换即时跟进。

严格边界：
  - 全部依据来自当日真实落盘信号与现有日K四因子分位，不臆造概率、收益、仓位与买卖指令；
  - 核心模型、四因子、每日五股、49 份定格哈希、42/42 镜像与线上概率一律不动。
"""
from __future__ import annotations

import datetime as dt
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

_LOCK = threading.Lock()
_LAST_TICK = 0.0
_LAST_SIG = ""
_CACHE: Optional[Dict[str, Any]] = None

LABELS = {
    "today_buy": "今日买入",
    "tomorrow_buy": "明日买入",
    "tomorrow_sell": "明日卖出",
    "hold": "继续持有",
}
ORDER = ("tomorrow_sell", "tomorrow_buy", "today_buy", "hold")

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
    "data/open_check.json",
    "data/enhance_comp_llm.json",
    "snapshot/mirror/api/ext_ztpool.json",
)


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
    """交易时段：与 server.market_phase / 前端 marketPhase() 逐段同口径。

    tradable=True 仅表示连续竞价、当日可下单窗口（09:30–11:30 / 13:00–14:57）；
    盘前、集合竞价、午休、收盘竞价、结算与收盘定格均为不可下单时段。
    """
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
    """标签判定阶段：10 段交易时段中文名，与 server / 前端完全同口径。"""
    return _session(now)["label"]


def _context(now: dt.datetime, day: str, sess: Dict[str, Any], carried: int = 0) -> Dict[str, Any]:
    """由 AI 模拟层按「当日交易日 + 开休盘时段 + 当日信号」自行判定语境，不套用固定文案。"""
    pid, tradable = sess["id"], sess["tradable"]
    if not dc.is_trading_day(day):
        mode, headline = "non_trading_day", "非交易日 · 不生成当日模拟交易判断，旧标签已清空"
    elif tradable:
        mode = "intraday_live"
        headline = sess["label"] + " · 开盘可下单，「今日买入」按当日落盘重点生效"
    elif pid in ("pre", "auction", "preopen"):
        mode = "pre_open"
        headline = sess["label"] + " · 尚未开盘，今日买入暂不生效；09:30 开盘后按当日信号同步"
    elif pid == "lunch":
        mode = "lunch_break"
        headline = "午间休市 · 暂停当日买入，今日重点顺延次日观察；13:00 开盘后恢复"
    elif pid in ("close_auction", "settle"):
        mode = "closing"
        headline = sess["label"] + " · 当日买入窗口已关闭，「今日买入」不再生效，今日重点顺延为「明日买入」"
    else:
        mode = "after_close"
        headline = "收盘定格 · 今日已休盘，「今日买入」不再生效，今日重点自动顺延为「明日买入」"
    return {
        "mode": mode, "day": day, "session": sess,
        "headline": headline,
        "today_effective": bool(tradable and dc.is_trading_day(day)),
        "carried_today": carried,
        "carry_note": ("今日重点顺延次日观察 %d 只" % carried) if carried else "",
        "next_update": sess["next_update"],
        "generated_at": now.isoformat(timespec="seconds"),
    }


def _sig(now: Optional[dt.datetime] = None) -> str:
    """平台全部上游信号 + 交易日 + 开休盘时段共同构成签名，任一变化即视为需重算。"""
    n = now or _bj_now()
    sess = _session(n)
    parts = ["day:" + _expected_day(n), "stage:" + sess["label"],
             "session:" + sess["id"], "tradable:" + ("1" if sess["tradable"] else "0")]
    for rel in SIGNAL_FILES:
        p = os.path.join(BASE_DIR, rel)
        try:
            st = os.stat(p)
            parts.append("%s:%d:%d" % (rel, st.st_mtime_ns, st.st_size))
        except OSError:
            parts.append(rel + ":none")
    return "|".join(parts)


def _expected_day(now: dt.datetime) -> str:
    """与 open_check / server.market_phase 同口径：09:30 起应展示交易日即当日。"""
    return now.date().isoformat()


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


def build(now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """全 A 逐只生成四状态标签，原子落盘；已有同签名结果直接复用。"""
    global _LAST_SIG, _CACHE
    n = now or _bj_now()
    day = _expected_day(n)
    sess = _session(n)
    phase = sess["label"]
    sig = _sig(n)
    if not dc.is_trading_day(day) or sess["id"] in ("pre", "auction", "preopen"):
        reason = "non_trading_day" if not dc.is_trading_day(day) else "before_open"
        doc = {"schema": "ai_sim_tags/v1", "ok": True, "date": day, "stale": True,
               "reason": reason, "phase": phase, "session": sess,
               "context": _context(n, day, sess, 0),
               "sig": "", "count": 0, "tags": {}, "summary": {},
               "generated_at": n.isoformat(timespec="seconds"),
               "note": "非交易日或开盘前不生成当日模拟交易标签，禁止旧判断提前生效"}
        aio.atomic_write_json(OUT, doc)
        _CACHE, _LAST_SIG = doc, ""
        return doc

    with _LOCK:
        if not force and sig == _LAST_SIG and _CACHE is not None \
                and _CACHE.get("date") == day and _CACHE.get("phase") == phase:
            return _CACHE
        # 进程重启后仍复用同签名、同阶段的落盘结果，避免旧阶段判断被当成最新
        if not force:
            disk = _readj(OUT)
            if disk and disk.get("date") == day and disk.get("phase") == phase \
                    and disk.get("sig") == sig and not disk.get("stale"):
                _CACHE, _LAST_SIG = disk, sig
                return disk

        cache = ref_kline.load_cache()
        scores = ref_kline.universe_scores(day)
        if not cache or not scores:
            return {"ok": False, "date": day, "stale": True, "reason": "kline_missing",
                    "count": 0, "tags": {}, "summary": {}}

        sigs = _collect(day)
        syms = cache.get("symbols") or {}
        # 四因子综合分全 A 前 0.5%（约 22 只），作为正交次日观察候选
        ordered = sorted(scores.items(), key=lambda kv: (-kv[1].get("score_raw", 0), kv[0]))
        top_n = max(1, int(len(ordered) * 0.005))
        top_factor = [s[2:] for s, _ in ordered[:top_n]]

        tradable = sess["tradable"]
        carry_note = "" if tradable else "（%s不可下单·今日信号转次日观察）" % sess["label"]
        tags: Dict[str, Dict[str, Any]] = {}
        summary = {k: 0 for k in ORDER}
        summary["risk_flagged"] = 0
        summary["carried_today"] = 0
        focus = {k: [] for k in ("today_buy", "tomorrow_buy", "tomorrow_sell")}
        core = sigs["core"]

        top_set = set(top_factor)

        def decide(c6: str, sc: Dict[str, Any], has_factor: bool = True) -> Dict[str, Any]:
            """统一判定：有日K四因子用四因子，缺失样本仅按当日落盘信号，不臆造概率。"""
            base = float(sc.get("base_pct") or 0.0)
            sell_why = list(sigs["sell"].get(c6) or [])
            if has_factor and base <= -7.0 and float(sc.get("score_raw") or 0.5) < 0.5:
                sell_why.append("当日大跌且四因子走弱")
            # 核心重点名单（每日五股 / AI预测 / 09:45·13:15 / 04持仓）不被旁路规则降级为卖出，
            # 仅附风险提示，避免与平台核心定格口径冲突。
            warn = ""
            if sell_why and c6 in core:
                warn = "⚠ " + "；".join(dict.fromkeys(sell_why))[:60]
                sell_why = []
            if warn:
                summary["risk_flagged"] += 1

            if sell_why:
                state = "tomorrow_sell"
                why = "；".join(dict.fromkeys(sell_why))[:110]
                pri = 1
            else:
                tmr = list(sigs["tomorrow"].get(c6) or [])
                if c6 in top_set:
                    tmr.append("四因子综合分全A前0.5%")
                tdy = list(sigs["today"].get(c6) or [])
                if tradable and tdy:
                    # 仅开盘可交易时段输出「今日买入」
                    state, why, pri = "today_buy", "；".join(dict.fromkeys(tdy))[:110], 2
                elif tmr or tdy:
                    # 盘前/集合竞价/午休/收盘竞价/结算/收盘定格：今日信号一律顺延次日观察，不产生当日买入
                    merged = list(dict.fromkeys(tmr + tdy))
                    why = "；".join(merged)[:110]
                    if not tradable and tdy:
                        why = (why + carry_note)[:150]
                        summary["carried_today"] += 1
                    state, why, pri = "tomorrow_buy", why, 1
                else:
                    state, why, pri = "hold", "无当日重点信号 · 维持观察，不新增买卖动作", 3
                if warn:
                    why += "（" + warn + "）"

            summary[state] += 1
            if state in focus:
                focus[state].append(c6)
            entry = {
                "s": state, "l": LABELS[state], "why": why, "pri": pri,
                "f": {"mom5": sc.get("mom5"), "mom20": sc.get("mom20"),
                      "vr": sc.get("vr"), "amp": sc.get("amp"),
                      "score_raw": sc.get("score_raw"),
                      "base_pct": round(base, 2) if has_factor else None},
            }
            if warn:
                entry["warn"] = warn
            return entry

        for sym, _ent in syms.items():
            c6 = sym[2:] if len(sym) > 2 and sym[:2] in ("sh", "sz", "bj") else _code6(sym)
            if len(c6) != 6:
                continue
            tags[c6] = decide(c6, scores.get(sym, {}), True)

        # 平台各板块选出的个股全量补齐：日K缓存未覆盖的科创板/涨停池/互补研判票同样逐只标注
        extra = set(core) | set(sigs["today"]) | set(sigs["tomorrow"]) | set(sigs["sell"])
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
        for c6 in sorted(extra - set(tags.keys())):
            e = decide(c6, {}, False)
            e["why"] = (e["why"] + "；日K四因子样本未覆盖，仅按当日落盘信号标注")[:170]
            tags[c6] = e

        doc = {
            "schema": "ai_sim_tags/v1", "ok": True, "date": day, "stale": False,
            "phase": phase, "session": sess, "sig": sig, "count": len(tags), "summary": summary,
            "context": _context(n, day, sess, summary.get("carried_today", 0)),
            "focus_today": focus["today_buy"], "focus_tomorrow": focus["tomorrow_buy"],
            "avoid_tomorrow": focus["tomorrow_sell"],
            "sources": {
                "top5": sigs["top5"], "ai_forecast": sigs["forecast"],
                "pick945": sigs["p945"], "pick1315": sigs["p1315"],
                "alpha_holds": sigs["shadow_holds"], "alpha_watch": sigs["shadow_watch"],
                "event_high": sigs["risk_high"], "pattern_accel": sigs["accel"],
                "factor_top_n": top_n,
            },
            "tags": tags,
            "generated_at": n.isoformat(timespec="seconds"),
            "note": ("AI 模拟交易状态标签（三动作四状态）· 全A真实日K四因子 + 当日落盘信号透明规则生成；"
                     "「今日买入」仅在开盘可交易时段生效，盘前/午休/收盘等非可交易时段自动顺延次日观察；"
                     "仅作今日/明日观察优先级标注，不自动交易、不产生新概率与收益、不构成投资建议；"
                     "核心模型/四因子/每日五股/定格档案均未改动"),
            "bypass_only": True, "model_unchanged": True,
        }
        aio.atomic_write_json(OUT, doc)
        _CACHE, _LAST_SIG = doc, sig
        return doc


def _empty(want: str, reason: str, sess: Optional[Dict[str, Any]] = None,
           now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    n = now or _bj_now()
    s = sess or _session(n)
    return {"ok": True, "date": want, "stale": True, "count": 0,
            "phase": s.get("label", ""), "session": s,
            "context": _context(n, want, s, 0),
            "tags": {}, "summary": {k: 0 for k in ORDER},
            "focus_today": [], "focus_tomorrow": [], "avoid_tomorrow": [],
            "reason": reason}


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
    """20s 守护循环 / API 请求内调用：上游或阶段一变即重建，绝不沿用旧判断。"""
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
                "count": doc.get("count"), "summary": doc.get("summary")}
    except Exception as e:
        return {"status": "error", "error": "%s: %s" % (type(e).__name__, str(e)[:120])}


def self_test() -> None:
    d = load()
    assert d["ok"] and isinstance(d.get("tags"), dict)
    assert all(v.get("s") in LABELS for v in d["tags"].values())
    assert _code6("sh600000") == "600000" and _code6(600000) == "600000"
    stale = load("2020-01-01")
    assert stale["stale"] and not stale["tags"]
    print("ai_sim_tag self-test OK: labels=%s" % sorted(LABELS.keys()))


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        self_test()
    else:
        r = build(force=("--force" in sys.argv))
        print(json.dumps({k: r.get(k) for k in ("ok", "date", "phase", "stale", "count", "summary", "generated_at")},
                         ensure_ascii=False, indent=2))
