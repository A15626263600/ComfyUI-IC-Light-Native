# -*- coding: utf-8 -*-
"""开盘即时核查 + 全时段当日数据准入（禁止旧数据当新数据）

职责边界：
  - 只读核查各关键数据域的真实内部日期与应展示交易日，输出 data/open_check.json；
  - 交易日 09:30 开盘立即强制核查，其后由 daily_cycle 每 20s 低频复核；
  - 任一「当日应产出」域出现旧日期，一律标 stale 并列入 auto_rerun，绝不把上一期冒充今日；
  - 不修改核心模型、四因子、每日五股、49 份定格哈希与 42/42 只读镜像。
"""
import datetime as dt
import json
import os
import time
from typing import Any, Dict, List, Optional

from engine import atomic_io as aio

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(BASE_DIR, "data", "open_check.json")
MIN_INTERVAL = 30.0
TZ8 = dt.timezone(dt.timedelta(hours=8))

CN_HOLIDAYS = {
    '2026-01-01', '2026-01-02',
    '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-23',
    '2026-04-06', '2026-05-01', '2026-05-04', '2026-05-05', '2026-06-19', '2026-09-25',
    '2026-10-01', '2026-10-02', '2026-10-05', '2026-10-06', '2026-10-07',
    '2026-01-04', '2026-02-14', '2026-02-28', '2026-05-09', '2026-09-20', '2026-10-10',
}

# (key, 实际生效路径候选（按优先级）, 日期字段候选, 应产出时点 hm, 缺失/过期是否触发自动重跑)
ITEMS = (
    ("premarket_review", ("snapshot/live/premarket_review.json",
                          "snapshot/mirror/data/premarket_review.json"),
     ("date", "latest_date"), 8 * 60 + 45, False),
    ("pick945", ("snapshot/autogen/pick945.json", "snapshot/mirror/data/pick945.json"),
     ("latest_date", "date"), 9 * 60 + 45, "0945"),
    ("ai_forecast", ("data/ai_forecast.json",), ("date",), 9 * 60 + 50, False),
    ("alpha_shadow", ("data/alpha_shadow.json",), ("date",), 9 * 60 + 35, False),
    ("event_risk", ("data/event_risk.json",), ("date", "generated_at"), 9 * 60 + 35, False),
    ("pick1315", ("snapshot/autogen/pick1315.json", "snapshot/mirror/data/pick1315.json"),
     ("latest_date", "date"), 13 * 60 + 15, "1315"),
    ("daily_verification", ("snapshot/data/daily_verification.json",),
     ("verification_date", "quote_date"), 15 * 60 + 12, False),
)

_LAST: Dict[str, float] = {"t": 0.0}


def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def is_trading_day(s: str) -> bool:
    d = dt.date.fromisoformat(s[:10])
    return d.weekday() < 5 and s[:10] not in CN_HOLIDAYS


def _readj(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _doc_date(doc: Dict[str, Any], keys: tuple) -> str:
    for k in keys:
        v = doc.get(k)
        if not isinstance(v, str) or len(v) < 8 or not v[:4].isdigit():
            continue
        s = v[:10]
        if len(s) == 10 and s[4] == "-" and s[7] == "-":
            return s
        if len(v) == 8 and v[4:6].isdigit() and v[6:8].isdigit():
            return v[:4] + "-" + v[4:6] + "-" + v[6:8]
    return ""


def check(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """实时核查各域日期；返回 open_check 报告（不落盘）。"""
    n = now or bj_now()
    today = n.date().isoformat()
    hm = n.hour * 60 + n.minute
    trading = is_trading_day(today)
    # 严禁旧数据当新数据：交易日所有盘中/盘后产出必须严格等于 today
    day = today
    items: List[Dict[str, Any]] = []
    stale: List[str] = []
    auto_rerun: List[str] = []

    for key, paths, dkeys, due, rerun in ITEMS:
        doc, d, rel = None, "", paths[-1]
        for cand_rel in paths:  # 与 server 当日可写层优先级一致：当日版本优先于镜像旧日期
            cand = _readj(os.path.join(BASE_DIR, cand_rel))
            cd = _doc_date(cand, dkeys) if cand else ""
            if cd == day:
                doc, d, rel = cand, cd, cand_rel
                break
            if doc is None:
                doc, d, rel = cand, cd, cand_rel
        if not trading or hm < due:
            status = "not_due"
        elif not doc or not d:
            status = "missing"
        elif d != day:
            status = "stale"
        else:
            status = "fresh"
        it = {"key": key, "path": rel, "date": d or None, "expected": day,
              "due": "%02d:%02d" % (due // 60, due % 60), "status": status}
        if status in ("stale", "missing"):
            stale.append(key)
            if isinstance(rerun, str) and hm >= due:
                auto_rerun.append(rerun)
        items.append(it)

    # 逐项归属平台：任一平台待产出只影响该平台，不阻断其余 7 个平台当日产出
    key_pf = {"premarket_review": ("00", "war"), "ai_forecast": ("00", "war"),
              "pick945": ("03", "picks"), "pick1315": ("03", "picks"),
              "alpha_shadow": ("04", "alpha"), "event_risk": ("06", "event"),
              "daily_verification": ("全局", "audit")}
    scope = [{"key": k, "platform_no": key_pf.get(k, ("—", ""))[0],
              "platform": key_pf.get(k, ("", "—"))[1], "status": "stale"}
             for k in stale]
    return {
        "ok": not stale,
        "trading_day": trading,
        "data_date": day,
        "checked_at": n.isoformat(timespec="seconds"),
        "phase_hm": hm,
        "items": items,
        "stale": stale,
        "platform_scope": scope,
        "cross_platform_blocking": 0,
        "auto_rerun": sorted(set(auto_rerun)),
        "rule": "禁止旧数据当新数据：应展示交易日数据必须为当日；缺失/旧日期一律标 stale 并触发自动重跑，绝不冒充；每项仅归属对应平台，不阻断其它平台",
    }


def run(now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """幂等落盘核查报告；force=True 用于 09:30 开盘立即核查。"""
    if not force and time.time() - _LAST["t"] < MIN_INTERVAL:
        return _readj(OUT) or check(now)
    rep = check(now)
    _LAST["t"] = time.time()
    try:
        aio.atomic_write_json(OUT, rep, indent=2)
    except Exception:
        pass
    return rep


if __name__ == "__main__":
    print(json.dumps(run(force=True), ensure_ascii=False, indent=2))
