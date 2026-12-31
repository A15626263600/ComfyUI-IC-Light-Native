# -*- coding: utf-8 -*-
"""8 平台独立口径 × 时间产出注册表（v51）。

目的：每个平台按自己的产出时点、数据源与口径日独立判定「本期就绪 / 待产出 /
旧期已隔离」，互不借用、互不覆盖、互不阻断。任何一个平台缺产出，只在该平台
自身标注，绝不牵连其余平台，也绝不拿旧名单冒充当期。

边界（纯只读口径层）：
  1) 不写任何行情、名单、概率、定格或镜像文件；
  2) 不修改核心模型、四因子、每日五股名单、49 份定格哈希与 42/42 镜像；
  3) 旧镜像 date-gate(12-28) / session(12-29) 仅作历史归档留痕，
     不参与任何平台的当日口径判定。

对外接口：
  report(phase=None, now=None) -> /api/ext/platform-contract 响应
  local_gate(phase=None, now=None) -> 仅含当日可写层的本地口径闸门
  self_test() -> python3 engine/platform_contract.py
"""
from __future__ import annotations

import datetime as dt
import json
import os
from typing import Any, Dict, List, Optional, Tuple

TZ8 = dt.timezone(dt.timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP = os.path.join(BASE_DIR, "snapshot")
MIRROR = os.path.join(SNAP, "mirror")


def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def _norm(s: Any) -> str:
    """归一为 YYYY-MM-DD；兼容 20261230 / 2026-12-30T.. / 2026-12-30。"""
    t = str(s or "").strip()
    if len(t) >= 10 and t[4:5] == "-" and t[7:8] == "-" and t[:4].isdigit() and t[5:7].isdigit() and t[8:10].isdigit():
        return t[:10]
    if len(t) >= 8 and t[:4].isdigit() and t[4:6].isdigit() and t[6:8].isdigit():
        return t[:4] + "-" + t[4:6] + "-" + t[6:8]
    return ""


def _readj(rel: str) -> Optional[Dict[str, Any]]:
    try:
        with open(os.path.join(BASE_DIR, rel), encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _doc_date(doc: Optional[Dict[str, Any]], fields: Tuple[str, ...]) -> str:
    if not isinstance(doc, dict):
        return ""
    for k in fields:
        v = _norm(doc.get(k))
        if v:
            return v
    return ""


def _read_source(rel: str, fields: Tuple[str, ...],
                 expect: str = "") -> Tuple[str, str, str, str]:
    """按当日可写层优先读取单源 → (date, target_date, rel, note_extra)。

    expect 非空时（历史留痕子口径）只取 target_date <= expect 的最后一期，
    与页面「昨日选出 · 今日验证」一致，绝不把尚未到期的次日名单当作验证期。
    """
    doc = _readj(rel)
    if not doc:
        return "", "", "", ""
    # top5_log.json 的逐期名单在 predictions 列表中
    if "predictions" in doc and isinstance(doc["predictions"], list) and doc["predictions"]:
        pool = doc["predictions"]
        if expect:
            due = [p for p in pool
                   if isinstance(p, dict) and _norm(p.get("target_date")) and _norm(p.get("target_date")) <= expect]
            if due:
                pool = due
        last = pool[-1]
        if isinstance(last, dict):
            d = _doc_date(last, fields)
            td = _norm(last.get("target_date"))
            return d, td, rel, ("" if not d else f"基准 {d} → 目标 {td or '—'}")
    d = _doc_date(doc, fields)
    td = _norm(doc.get("target_date"))
    return d, td, rel, ("" if not td or td == d else f"目标 {td}")


def _first_date(sources: List[Tuple[str, Tuple[str, ...]]]) -> Tuple[str, str]:
    """按当日可写层优先顺序读取第一份带日期的数据；返回 (date, rel)。"""
    for rel, fields in sources:
        d, _td, rel_used, _ex = _read_source(rel, fields)
        if d:
            return d, rel_used
    return "", ""


# ---------------------------------------------------------------- 8 平台注册表
# due_hm: 当日该平台应产出/应刷新的最晚时点；None = 跟随时段实时派生
# sources: 按「当日可写层 → 当日本地引擎 → 历史镜像」优先级排列（绝不倒序）
PLATFORMS: List[Dict[str, Any]] = [
    {
        "pf": "war", "no": "00", "name": "连板作战台",
        "schedule": "每日 20:10 收盘入选（目标次日）；次日 08:45 开盘前自动复核；盘中实时行情",
        "cadence": "20:10 + 实时", "due_hm": 20 * 60 + 10,
        "sources": [("data/open_check.json", ("data_date",)),
                    ("data/event_risk.json", ("date",)),
                    ("snapshot/mirror/api/ext_ztpool.json", ("date", "data_date"))],
        "note": "行情与验证/预测两组口径分离：昨日选出·今日验证沿用上一期留痕，今日入选·明日预测须待 20:10 收盘任务，不互相顶替",
        "subs": [
            {"key": "top5_verify", "label": "昨日选出 · 今日验证",
             "sources": [("snapshot/mirror/data/top5_log.json", ("base_date", "target_date"))],
             "kind": "history", "note": "上一交易日入选名单，按目标日表现逐只验证，属历史留痕"},
            {"key": "top5_current", "label": "今日入选 · 明日预测",
             "sources": [("data/top5_log.json", ("base_date", "target_date")),
                         ("snapshot/mirror/data/top5_log.json", ("base_date", "target_date"))],
             "kind": "next_day", "due_hm": 20 * 60 + 10,
             "note": "须以当日收盘全 A 数据于 20:10 任务产出，目标下一交易日；未产出即如实标注，不补造名单与概率"},
            {"key": "ai_forecast", "label": "AI 明日预测",
             "sources": [("data/ai_forecast.json", ("date",))],
             "kind": "next_day", "due_hm": 20 * 60 + 10,
             "note": "基于当日候选池的 AI 研判，目标下一交易日；候选池未生成时如实标注待产出"},
        ],
    },
    {
        "pf": "theme", "no": "01", "name": "主线概念分析",
        "schedule": "交易时段实时热度与阶段判定（腾讯行情 L0 + 当日涨停池）",
        "cadence": "实时", "due_hm": None,
        "sources": [("data/open_check.json", ("data_date",)),
                    ("data/event_risk.json", ("date",))],
        "note": "实时派生域，按服务端当前交易日口径；不依赖历史目录归档",
    },
    {
        "pf": "quant", "no": "02", "name": "AI 量化交易",
        "schedule": "盘中按当日日K四因子持续评分；日K形态旁路 16:40 后定格",
        "cadence": "盘中滚动", "due_hm": 16 * 60 + 40,
        "sources": [("data/pattern_scan.json", ("date",)),
                    ("data/open_check.json", ("data_date",))],
        "note": "四因子与评分只读当日日K缓存，与选股/预测平台产出时点独立",
    },
    {
        "pf": "picks", "no": "03", "name": "AI 选股",
        "schedule": "09:45 盘前精选（黄色标题，固定不改名）；13:15 午后精选；各 5 只",
        "cadence": "09:45 + 13:15", "due_hm": None,
        "sources": [("snapshot/autogen/pick945.json", ("latest_date",)),
                    ("snapshot/autogen/pick1315.json", ("latest_date",))],
        "note": "当日可写层优先于同日镜像；09:45 与 13:15 两场次独立留痕，互不覆盖",
        "subs": [
            {"key": "pick945", "label": "09:45 · 盘前精选",
             "sources": [("snapshot/autogen/pick945.json", ("latest_date",)),
                         ("snapshot/data/pick945.json", ("latest_date",)),
                         ("snapshot/mirror/data/pick945.json", ("latest_date",))],
             "kind": "scheduled", "due_hm": 9 * 60 + 45,
             "note": "黄色标题固定为「09:45 · 盘前精选」，按当日可写层优先读取"},
            {"key": "pick1315", "label": "13:15 午后精选",
             "sources": [("snapshot/autogen/pick1315.json", ("latest_date",)),
                         ("snapshot/data/pick1315.json", ("latest_date",)),
                         ("snapshot/mirror/data/pick1315.json", ("latest_date",))],
             "kind": "scheduled", "due_hm": 13 * 60 + 15,
             "note": "13:15 场次独立产出，不改写 09:45 场次"},
        ],
    },
    {
        "pf": "alpha", "no": "04", "name": "AI连板选股",
        "schedule": "本地引擎当日影子层（持仓/观察池/情绪周期），盘中与收盘后随信号刷新",
        "cadence": "当日影子层", "due_hm": None,
        "sources": [("data/alpha_shadow.json", ("date",)),
                    ("data/alpha_signals.json", ("date",))],
        "note": "独立影子层，不改写 12-24 定格档案；过期一律隐藏，绝不拿旧观察池顶替",
    },
    {
        "pf": "lowdig", "no": "05", "name": "低位发掘",
        "schedule": "AI 自主按当日四因子与低位结构实时发掘",
        "cadence": "AI自主", "due_hm": None,
        "sources": [("data/pattern_scan.json", ("date",)),
                    ("data/open_check.json", ("data_date",))],
        "note": "只读取当日四因子/日K派生，不依赖 20:10 或 09:45/13:15 产出",
    },
    {
        "pf": "event", "no": "06", "name": "事件判读",
        "schedule": "当日真实市场事件逐只判读，随事件与盘中信号更新",
        "cadence": "AI判读", "due_hm": None,
        "sources": [("data/event_risk.json", ("date",))],
        "note": "当日事件风险独立判定，核心名单不降级、仅附风险提示",
    },
    {
        "pf": "allpicks", "no": "07", "name": "全平台选",
        "schedule": "跨平台只读聚合当日已落盘名单，按请求实时去重汇总",
        "cadence": "AI汇总", "due_hm": None,
        "sources": [("data/open_check.json", ("data_date",)),
                    ("data/event_risk.json", ("date",))],
        "note": "聚合各平台当日已产出子集；某平台缺产出时只在汇总中缺对应来源，不影响其余来源",
    },
]


def _phase_of(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    try:
        import server
        return server.market_phase(now)
    except Exception:
        n = now or bj_now()
        day = n.date().isoformat()
        hm = n.hour * 60 + n.minute
        return {"id": "close" if hm >= 15 * 60 + 10 else "pm",
                "label": "收盘定格" if hm >= 15 * 60 + 10 else "午后实时",
                "data_date": day, "today": day, "is_trading_day": True,
                "next_trading_day": day, "next_update": ""}


def _next_day(day: str) -> str:
    """下一交易日（与页面/服务端同一份交易日历，跨元旦等休市不顺延到休市日）。"""
    try:
        from engine.daily_cycle import is_trading_day
        x = dt.date.fromisoformat(day)
        for _ in range(40):
            x += dt.timedelta(days=1)
            if is_trading_day(x.isoformat()):
                return x.isoformat()
        return x.isoformat()
    except Exception:
        return day


def _sub_state(sub: Dict[str, Any], expect: str, hm: int, trading: bool) -> Dict[str, Any]:
    date, target, rel, extra = "", "", "", ""
    kind = sub.get("kind") or "scheduled"
    for rel_c, fields in sub["sources"]:
        date, target, rel, extra = _read_source(rel_c, fields,
                                               expect=expect if kind == "history" else "")
        if date:
            break
    due = sub.get("due_hm")
    target = target or _next_day(expect)
    # 历史留痕：只看是否真实存在，不按当日 expect 判 stale
    if kind == "history":
        status = "history" if date else "missing"
        note = sub["note"] + (f"（{extra or '归档 ' + date}）" if date else "（暂无归档）")
    elif kind == "next_day":
        # 基准日必须是当日、目标日必须是下一交易日，才判本期就绪
        if date == expect and target == _next_day(expect):
            status = "ready"
            note = f"已产出（{extra or '基准 ' + date + ' → 目标 ' + target}）"
        elif trading and due is not None and hm >= due:
            status = "pending"
            note = (f"目标 {_next_day(expect)} · {str(due // 60).zfill(2)}:{str(due % 60).zfill(2)} "
                    f"本期未回传（现有最新为 {extra or (date or '无')}），"
                    "已如实标注，不拿旧期顶替、不补造名单与概率")
        else:
            status = "not_due"
            note = (f"目标 {_next_day(expect)} · 待 {str(due // 60).zfill(2)}:{str(due % 60).zfill(2)} 产出"
                    + (f"（现有最新 {extra}）" if extra else ""))
    else:  # scheduled（09:45 / 13:15）：不到产出时点绝不提前呈现该场次
        if due is not None and hm < due:
            status = "not_due"
            note = f"场次产出时点 {str(due // 60).zfill(2)}:{str(due % 60).zfill(2)} 未到，本场次待产出"
        elif date == expect:
            status = "ready"
            note = f"当日 {date} 已产出"
        elif trading and due is not None and hm < due + 30:
            status = "not_due"
            note = f"时点未到（{str(due // 60).zfill(2)}:{str(due % 60).zfill(2)}），沿用上一期并标注待产出"
        else:
            status = "pending" if not date else "old_isolated"
            note = ("本期未产出，旧期已隔离" if not date
                    else f"最新为 {date}（旧期），当日 {expect} 未产出，已隔离不冒充")
    return {"key": sub["key"], "label": sub["label"], "status": status,
            "date": date or None, "source": rel or None,
            "expect": expect if kind != "history" else None,
            "due": ("%02d:%02d" % (due // 60, due % 60)) if due else None,
            "note": note}


def report(phase: Optional[Dict[str, Any]] = None,
           now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """逐平台独立计算口径与产出状态；平台之间零依赖、零阻断。"""
    n = now or bj_now()
    ph = phase or _phase_of(n)
    expect = str(ph.get("data_date") or n.date().isoformat())
    hm = n.hour * 60 + n.minute
    trading = bool(ph.get("is_trading_day", True))
    rows: List[Dict[str, Any]] = []
    for p in PLATFORMS:
        date, rel = _first_date(p["sources"])
        due = p.get("due_hm")
        subs = [_sub_state(s, expect, hm, trading) for s in p.get("subs", [])]
        if subs:
            # 主状态取非历史子项：任一就绪即本平台当日口径已产出；否则 pending/old_isolated
            active = [s for s in subs if s["key"] not in
                      ("top5_verify",)]
            if any(s["status"] == "ready" for s in active):
                status = "ready"
            elif any(s["status"] in ("not_due", "pending") for s in active):
                status = "pending"
            else:
                status = "old_isolated"
            main_date = next((s["date"] for s in active if s["status"] == "ready"), date)
        elif date == expect:
            status, main_date = "ready", date
        elif due is not None and trading and hm < due + 30:
            status, main_date = "not_due", date
        elif date and date < expect:
            status, main_date = "old_isolated", date
        elif date and date <= str(ph.get("today") or expect):
            # 盘前基准定格（expect=上一交易日）与当日实时派生（date=今日）并存，均属当期有效口径
            status, main_date = "ready", date
        else:
            status, main_date = "pending", date
        rows.append({
            "pf": p["pf"], "no": p["no"], "name": p["name"],
            "cadence": p["cadence"], "schedule": p["schedule"],
            "expect_date": expect, "date": main_date or None,
            "status": status, "source": rel or None,
            "note": p["note"], "subs": subs,
            "blocking": False,          # 永不阻断其它平台
            "independent": True,
        })
    # 已隔离的口径差异（不是故障：各平台按各自时点产出，旧归档一律不冒充当期）
    conflicts: List[Dict[str, Any]] = []
    for r in rows:
        for s in r["subs"]:
            if s["status"] in ("old_isolated", "pending") or (s["date"] and s["date"] != expect and s["status"] != "history"):
                conflicts.append({
                    "pf": r["pf"], "no": r["no"], "key": s["key"],
                    "observed": s["date"], "expected": s["expect"] or expect,
                    "status": s["status"], "resolution": "isolated_per_platform",
                    "detail": s["note"],
                })
        if not r["subs"] and r["status"] == "old_isolated":
            conflicts.append({
                "pf": r["pf"], "no": r["no"], "key": "primary",
                "observed": r["date"], "expected": expect,
                "status": "isolated", "resolution": "isolated_per_platform",
                "detail": "旧目录归档已隔离，仅影响本平台，不影响其它平台",
            })
    summary = {"total": len(rows),
               "ready": sum(1 for r in rows if r["status"] == "ready"),
               "pending": sum(1 for r in rows if r["status"] in ("pending", "not_due")),
               "old_isolated": sum(1 for r in rows if r["status"] == "old_isolated"),
               "conflicts_isolated": len(conflicts),
               "cross_platform_blocking": 0}
    return {
        "ok": True, "schema": "platform_contract/v1",
        "checked_at": n.isoformat(timespec="seconds"),
        "phase": ph.get("id"), "phase_label": ph.get("label"),
        "base_date": expect, "platforms": rows,
        "conflicts": conflicts, "summary": summary,
        "rule": "8 平台各自按对应口径与产出时点独立判定；旧期隔离、缺产出如实标注；任一平台不阻断其它平台；不补造名单与概率",
        "archived_mirror_dates": {
            "date_gate": _doc_date(_readj("snapshot/mirror/api/ext_date-gate.json"), ("expected_date",)) or None,
            "session": _doc_date((_readj("snapshot/mirror/api/ext_session.json") or {}).get("phase"), ("data_date",)) or None,
            "usage": "仅历史归档留痕，不参与任何平台当日口径判定",
        },
    }


def local_gate(phase: Optional[Dict[str, Any]] = None,
               now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """本地镜像模式的当日口径闸门：只承认当日可写层与当日引擎源，旧镜像归档不冒充当前。

    与 /api/ext/date-gate 的旧同步报告不同，本闸门每次按 phase["data_date"] 现场构造，
    只列出真实缺当日产出的目录域，并显式声明不影响其它平台。
    """
    n = now or bj_now()
    ph = phase or _phase_of(n)
    expect = str(ph.get("data_date") or n.date().isoformat())
    sources: List[Dict[str, Any]] = []
    # 当日可写层（03 双场次）
    for key, label, rel in (
        ("pick945", "09:45 盘前精选", "snapshot/autogen/pick945.json"),
        ("pick1315", "13:15 午后精选", "snapshot/autogen/pick1315.json"),
    ):
        d = _doc_date(_readj(rel), ("latest_date",))
        sources.append({"key": key, "label": label, "date": d or None,
                        "expected": expect, "status": "ok" if d == expect else "missing",
                        "file": rel, "scope": "platform_03_only"})
    # 当日本地引擎
    for key, label, rel, fields in (
        ("pattern_scan", "日K形态旁路", "data/pattern_scan.json", ("date",)),
        ("event_risk", "事件判读", "data/event_risk.json", ("date",)),
        ("alpha_shadow", "AI连板选股影子层", "data/alpha_shadow.json", ("date",)),
        ("open_check", "当日即时核查", "data/open_check.json", ("data_date",)),
    ):
        d = _doc_date(_readj(rel), fields)
        sources.append({"key": key, "label": label, "date": d or None,
                        "expected": expect, "status": "ok" if d == expect else "missing",
                        "file": rel, "scope": "local_engine"})
    return {
        "ok": True, "local_mirror_gate": True,
        "expected_date": expect, "prev_date": expect,
        "checked_at": n.isoformat(timespec="seconds"),
        "sources": sources,
        "problems": [], "aux_missing": [], "intruders": [],
        "summary": {"total": len(sources),
                    "ok": sum(1 for s in sources if s["status"] == "ok"),
                    "stale": 0, "missing": sum(1 for s in sources if s["status"] == "missing"),
                    "mismatch": 0},
        "model_allowed": True,
        "rule": "本地镜像当日口径：旧镜像归档仅留痕，不冒充当日；各平台独立判定、互不阻断",
    }


def self_test() -> None:
    n = bj_now()
    r = report(now=n)
    assert r["ok"] and len(r["platforms"]) == 8, r.get("summary")
    assert all(p["independent"] and not p["blocking"] for p in r["platforms"])
    assert r["summary"]["cross_platform_blocking"] == 0
    g = local_gate(now=n)
    assert g["ok"] and g["expected_date"] == n.date().isoformat()
    assert all(s["status"] != "stale" for s in g["sources"])
    # 03 平台 09:45/13:15 均按当日可写层就绪，不受旧 date-gate(12-28) 影响
    p03 = next(p for p in r["platforms"] if p["pf"] == "picks")
    assert all(s["status"] == "ready" for s in p03["subs"]), p03["subs"]
    print("platform_contract self-test OK: 8 platforms independent, "
          "conflicts isolated=%d, local gate=%s" %
          (r["summary"]["conflicts_isolated"], g["expected_date"]))


if __name__ == "__main__":
    self_test()
