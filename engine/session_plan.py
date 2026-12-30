# -*- coding: utf-8 -*-
"""时段 × 数据源统一编排层（M-20261224-18）。

解决「昨日数据今日呈现」：把 10 个交易时段下每个数据域的
「应展示日期 / 是否允许标实时 / 允许日期集合 / 展示口径」统一成一份可审计的规则表。

边界（不伪造、不改写数据）：
  1) 本模块只做口径判定（纯计算 + 只读审计），不写任何行情/快照文件；
  2) 行情类（本地 L0）在盘前/集合竞价/开盘静默/休市时段只允许上一交易日收盘，
     一律标「昨收（非今日）」，不得标实时/当前；
  3) 开盘后只允许当日；定时产出（09:45 / 13:15 / 20:10）在「时点 + 30 分钟宽限」前
     允许上一期并标「待产出」，宽限后仍为旧日期即判 stale/blocked；
  4) prev_ladder 与「昨日选出·今日验证」按设计允许 core_date；
  5) 历史旧日期（早于允许集合）一律 status=stale, blocked=True，由调用方硬拦截；
  6) macro 等跨日参考类允许引用最近一期，较旧仅提示（old_reference），不按行情错配拦截。

对外接口：
  phase_of(now)                  -> 当前时段（与 server.market_phase 同口径）
  plan(phase, gate, now)         -> /api/ext/session-plan 响应（含 16 个数据域 + 审计）
  audit_now(phase, gate, now)    -> 逐域数据日期审计（rows / summary / blocked / verdict）
  presentation_for(path, phase)  -> 给 _data_tag 补充时段口径字段
  judge(domain_or_path, date, phase) -> 单个数据日期是否被允许
  self_test()                    -> 自检（python3 engine/session_plan.py）
"""
from __future__ import annotations

import datetime as dt
import json
import os
from typing import Any, Dict, List, Optional, Tuple

TZ8 = dt.timezone(dt.timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP_DIR = os.path.join(BASE_DIR, "snapshot")
DATA_DIR = os.path.join(SNAP_DIR, "data")
API_DIR = os.path.join(SNAP_DIR, "api")
ZZ_DIR = os.environ.get("ZZSHARE_DATA_DIR") or "/workspace/concept_sidecar/data/zzshare"

GRACE_MIN = 30           # 定时产出时点后的宽限（分钟）：宽限前允许上一期并标「待产出」

# 与 server.py / index.html 同一份 A 股交易日历（2026）
CN_HOLIDAYS = {
    '2026-01-01', '2026-01-02',
    '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-23',
    '2026-04-06', '2026-05-01', '2026-05-04', '2026-05-05', '2026-06-19', '2026-09-25',
    '2026-10-01', '2026-10-02', '2026-10-05', '2026-10-06', '2026-10-07',
    '2026-01-04', '2026-02-14', '2026-02-28', '2026-05-09', '2026-09-20', '2026-10-10',
}

# 10 个交易时段：window 文案、基准日类型、说明、是否属于「只展示上一交易日收盘」时段
PHASES: Dict[str, Dict[str, Any]] = {
    "pre":           {"label": "盘前",         "window": "< 09:15",     "expect": "prev_close",
                      "note": "盘前只展示上一交易日收盘数据（昨收，非今日）", "prev_close_only": True},
    "auction":       {"label": "集合竞价",     "window": "09:15–09:25", "expect": "prev_close",
                      "note": "集合竞价时段行情类只允许上一交易日收盘并标「昨收（非今日）」", "prev_close_only": True},
    "preopen":       {"label": "开盘静默",     "window": "09:25–09:30", "expect": "prev_close",
                      "note": "竞价结束等待开盘，行情仍为上一交易日收盘口径", "prev_close_only": True},
    "am":            {"label": "早盘实时",     "window": "09:30–11:30", "expect": "today",
                      "note": "早盘交易时段，只允许当日实时数据", "prev_close_only": False},
    "lunch":         {"label": "午间休市",     "window": "11:30–13:00", "expect": "today",
                      "note": "午间休市，数据定格于 11:30", "prev_close_only": False},
    "pm":            {"label": "午后实时",     "window": "13:00–14:57", "expect": "today",
                      "note": "午后交易时段，只允许当日实时数据", "prev_close_only": False},
    "close_auction": {"label": "收盘集合竞价", "window": "14:57–15:00", "expect": "today",
                      "note": "收盘集合竞价，行情仍为当日", "prev_close_only": False},
    "settle":        {"label": "收盘结算",     "window": "15:00–15:10", "expect": "today",
                      "note": "收盘结算中，数据定格于 15:00，15:10 后完成定格", "prev_close_only": False},
    "close":         {"label": "收盘定格",     "window": "≥ 15:10",    "expect": "today",
                      "note": "今日收盘定格；20:10 后入选名单/复盘产出", "prev_close_only": False},
    "closed":        {"label": "休市",         "window": "全天",        "expect": "prev_close",
                      "note": "休市日只展示上一交易日收盘数据（昨收）", "prev_close_only": True},
}

# 16 个数据域（顺序与 /api/ext/session-plan 输出一致）
DOMAINS: List[Dict[str, Any]] = [
    {"key": "index_quote",  "label": "大盘指数",          "cls": "local",           "temporal": "intraday", "primary": "腾讯行情（L0）",           "backup": "zzshare 快照",      "ready": None},
    {"key": "stock_quote",  "label": "个股/五股行情",      "cls": "local",           "temporal": "intraday", "primary": "腾讯行情（L0）",           "backup": "行情定格",          "ready": None},
    {"key": "auction",      "label": "集合竞价",          "cls": "local",           "temporal": "auction",  "primary": "腾讯行情竞价（09:15–09:25）", "backup": "09:25 竞价结果",    "ready": None},
    {"key": "ztpool",       "label": "涨停池",            "cls": "cloud_primary",   "temporal": "intraday", "primary": "云端东财涨停池",           "backup": "zzshare 当日涨停池", "ready": None},
    {"key": "theme",        "label": "题材/板块热榜",      "cls": "zzshare_primary", "temporal": "intraday", "primary": "zzshare 当日快照",         "backup": "云端 api_theme",     "ready": None},
    {"key": "aiboost",      "label": "AI 全景聚合",        "cls": "zzshare_primary", "temporal": "intraday", "primary": "zzshare 当日快照",         "backup": "云端 aiboost",       "ready": None},
    {"key": "ladder",       "label": "连板梯队/二连板",    "cls": "cloud_primary",   "temporal": "intraday", "primary": "zzshare 当日涨停池 + 云端", "backup": "prev_ladder 昨日基准", "ready": None},
    {"key": "alpha",        "label": "06 连板信号",        "cls": "local",           "temporal": "intraday", "primary": "本地 alpha_signals（当日）", "backup": "云端 13:15 梯队",    "ready": None},
    {"key": "pick945",      "label": "09:45 选股",        "cls": "cloud_primary",   "temporal": "scheduled", "primary": "云端 pick945",            "backup": "zzshare 09:45 梯队", "ready": "09:45"},
    {"key": "pick1315",     "label": "13:15 选股/五股",    "cls": "cloud_primary",   "temporal": "scheduled", "primary": "云端 pick1315",           "backup": "zzshare 13:15 梯队", "ready": "13:15"},
    {"key": "top5_current", "label": "今日入选·明日预测",  "cls": "cloud_only",      "temporal": "scheduled", "primary": "云端 20:10 收盘后入选",   "backup": "—",                 "ready": "20:10"},
    {"key": "top5_verify",  "label": "昨日选出·今日验证",  "cls": "cloud_only",      "temporal": "prev_day",  "primary": "上一交易日名单 + 今日腾讯行情", "backup": "—",              "ready": None},
    {"key": "fundflow",     "label": "资金流",            "cls": "cloud_only",      "temporal": "archive",  "primary": "云端 top5_fundflow",     "backup": "last-good / 定格",   "ready": None},
    {"key": "eod",          "label": "收盘复盘",          "cls": "cloud_only",      "temporal": "scheduled", "primary": "云端 eod_latest",         "backup": "last-good / 定格",   "ready": "20:10"},
    {"key": "macro",        "label": "宏观/盘前新闻",      "cls": "cloud_only",      "temporal": "reference", "primary": "云端 ext_macro",          "backup": "last-good / 定格",   "ready": None},
    {"key": "prev_ladder",  "label": "上一交易日梯队",      "cls": "cloud_only",      "temporal": "prev_day",  "primary": "云端 prev_ladder",        "backup": "zzshare 梯队",       "ready": None},
]
DOMAIN_BY_KEY: Dict[str, Dict[str, Any]] = {d["key"]: d for d in DOMAINS}

GUARD = {
    "rule": "数据日期早于该时段允许日期 = 昨日数据今日呈现，一律拦截（blocked）并显式标注，不得标实时/当前",
    "realtime_phases": ["am", "pm"],
    "prev_close_only_phases": ["pre", "auction", "preopen", "closed"],
    "schedule_grace_min": GRACE_MIN,
    "schedule_ready": {"pick945": "09:45", "pick1315": "13:15", "top5_current": "20:10", "eod": "20:10"},
}

SOURCE_CLASSES = {
    "local": "腾讯行情 L0：不占网关，盘中 3s 轮询，休市定格",
    "zzshare_primary": "zzshare 当日快照主供（盘中每 4 分钟刷新），云端低频探测",
    "cloud_primary": "云端优先；限频/过期/未产出时 zzshare 当日保真接管",
    "cloud_only": "云端独有：缓存 → SWR → last-good → 收盘定格（逐级标注）",
}

# 平台路径 → 数据域（用于 data_tag / presentation_for）
PATH_DOMAIN: Dict[str, str] = {
    "api/ext/ztpool.json": "ztpool",
    "api/ext/ztpool": "ztpool",
    "data/web_hot.json": "theme",
    "data/api_theme.json": "theme",
    "api/ext/aiboost.json": "aiboost",
    "api/ext/aiboost": "aiboost",
    "data/api_continue.json": "ladder",
    "data/prev_ladder.json": "prev_ladder",
    "data/alpha_signals.json": "alpha",
    "data/pick945.json": "pick945",
    "data/pick945_validation.json": "pick945",
    "data/pick1315.json": "pick1315",
    "data/pick1315_validation.json": "pick1315",
    "data/top5_log.json": "top5_current",
    "data/top5_roll.json": "top5_current",
    "data/top5_fundflow.json": "fundflow",
    "data/eod_latest.json": "eod",
    "api/ext_macro.json": "macro",
    "api/ext/macro.json": "macro",
}

# 云端 date-gate sources 的 key → 本层数据域（web_hot/continue/ladder_identity 合并映射）
GATE_KEY_TO_DOMAIN: Dict[str, str] = {
    "ztpool": "ztpool", "theme": "theme", "web_hot": "theme",
    "continue": "ladder", "ladder_identity": "ladder",
    "aiboost": "aiboost", "prev_ladder": "prev_ladder",
    "eod": "eod", "fundflow": "fundflow",
    "alpha": "alpha", "pick945": "pick945", "pick1315": "pick1315",
}

# zzshare 当日快照可派生的域（网关限频时服务实际返回的当日数据来源）
ZZ_DOMAINS = {"ztpool", "theme", "aiboost", "ladder", "alpha", "pick945", "pick1315", "prev_ladder"}

# 本地文件兜底观测（相对 snapshot 目录；APP_DATA 相对应用根目录）。
# 当日可写层排在同日镜像之前：旧同步 date-gate 不得覆盖当日已落盘产出。
FALLBACK_FILES: Dict[str, Tuple[str, Tuple[str, ...]]] = {
    "pick945": ("AUTOGEN", ("pick945.json", "latest_date")),
    "pick1315": ("AUTOGEN", ("pick1315.json", "latest_date")),
    "fundflow": ("MIRROR", ("data/top5_fundflow.json", "latest")),
    "eod": ("MIRROR", ("data/eod_latest.json", "date")),
    "macro": ("MIRROR", ("api/ext_macro.json", "date")),
    "prev_ladder": ("MIRROR", ("data/prev_ladder.json", "date")),
    "alpha": ("APP_DATA", ("alpha_shadow.json", "date")),
}
# 每个域的候选观测源（按当日可写层 → 当日本地引擎 → 历史镜像顺序）
OBS_CANDIDATES: Dict[str, Tuple[Tuple[str, str], ...]] = {
    "pick945": (("snapshot/autogen/pick945.json", "latest_date"),
                ("snapshot/data/pick945.json", "latest_date"),
                ("snapshot/mirror/data/pick945.json", "latest_date")),
    "pick1315": (("snapshot/autogen/pick1315.json", "latest_date"),
                 ("snapshot/data/pick1315.json", "latest_date"),
                 ("snapshot/mirror/data/pick1315.json", "latest_date")),
    "alpha": (("data/alpha_shadow.json", "date"),
              ("data/alpha_signals.json", "date")),
}


# ---------------------------------------------------------------- 日历/时段
def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def _date(s: str) -> dt.date:
    return dt.date.fromisoformat(str(s)[:10])


def is_trading_day(s: str) -> bool:
    d = _date(s)
    return d.weekday() < 5 and str(s)[:10] not in CN_HOLIDAYS


def shift_day(s: str, delta: int) -> str:
    return (_date(s) + dt.timedelta(days=delta)).isoformat()


def prev_trading_day(s: str) -> str:
    x = shift_day(s, -1)
    for _ in range(40):
        if is_trading_day(x):
            return x
        x = shift_day(x, -1)
    return x


def next_trading_day(s: str) -> str:
    x = shift_day(s, 1)
    for _ in range(40):
        if is_trading_day(x):
            return x
        x = shift_day(x, 1)
    return x


def _hhmm_min(s: Optional[str]) -> Optional[int]:
    if not s:
        return None
    try:
        hh, mm = str(s).split(":")[:2]
        return int(hh) * 60 + int(mm)
    except Exception:
        return None


def _norm_date(v: Any) -> Optional[str]:
    """把 '20261224' / '2026-12-24' / '2026-12-24T13:15:10+08:00' 归一为 YYYY-MM-DD。"""
    if not v:
        return None
    s = str(v).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return None


def _short(d: Optional[str]) -> str:
    d = _norm_date(d)
    return d[5:] if d else "-"


def phase_of(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """由当前北京时间计算时段（与 server.market_phase 完全同口径）。"""
    n = now or bj_now()
    if n.tzinfo is None:
        n = n.replace(tzinfo=TZ8)
    else:
        n = n.astimezone(TZ8)
    t = n.date().isoformat()
    hm = n.hour * 60 + n.minute
    clk = n.strftime("%H:%M")
    trading = is_trading_day(t)
    # 15:10 收盘定格完成后才把当日作为收盘梯队归属日（core_date），此前 core 为上一交易日
    core = t if (trading and hm >= 15 * 60 + 10) else prev_trading_day(t)

    if not trading:
        pid, frozen, live, dd, clock = "closed", True, False, core, "15:00"
    elif hm < 9 * 60 + 15:
        pid, frozen, live, dd, clock = "pre", True, False, core, "15:00"
    elif hm < 9 * 60 + 25:
        pid, frozen, live, dd, clock = "auction", True, False, core, clk
    elif hm < 9 * 60 + 30:
        pid, frozen, live, dd, clock = "preopen", True, False, core, clk
    elif hm < 11 * 60 + 30:
        pid, frozen, live, dd, clock = "am", False, True, t, clk
    elif hm < 13 * 60:
        pid, frozen, live, dd, clock = "lunch", True, False, t, "11:30"
    elif hm < 14 * 60 + 57:
        pid, frozen, live, dd, clock = "pm", False, True, t, clk
    elif hm < 15 * 60:
        pid, frozen, live, dd, clock = "close_auction", True, False, t, clk
    elif hm < 15 * 60 + 10:
        pid, frozen, live, dd, clock = "settle", True, False, t, "15:00"
    else:
        pid, frozen, live, dd, clock = "close", True, False, t, "15:00"

    freeze_clock = clock if dd == t else "15:00"
    freeze_at = f"{dd}T{freeze_clock}:00+08:00" if frozen else n.isoformat(timespec="seconds")
    nd = next_trading_day(t) if (not trading or hm >= 15 * 60 + 10) else t
    if pid == "pre":
        next_update = f"{t} 09:15 集合竞价后"
    elif pid in ("auction", "preopen"):
        next_update = f"{t} 09:30 开盘"
    elif pid == "am":
        next_update = f"{t} 11:30 上午定格"
    elif pid == "lunch":
        next_update = f"{t} 13:00 午后开盘"
    elif pid in ("pm", "close_auction", "settle"):
        next_update = f"{t} 15:10 收盘定格完成"
    else:
        next_update = f"{nd} 09:30 开盘（下一交易日）"

    return {
        "id": pid, "label": PHASES[pid]["label"], "frozen": frozen, "live": live,
        "data_date": dd, "clock": clock, "core_date": core,
        "freeze_at": freeze_at, "next_update": next_update,
        "today": t, "is_trading_day": trading,
        "last_closed_trading_day": core, "next_trading_day": nd,
        "server_time": n.isoformat(timespec="seconds"),
    }


def _phase_now_hm(ph: Dict[str, Any]) -> int:
    """当前钟点（分钟）：优先用 server_time（真实时刻），不用定格 clock。"""
    st = ph.get("server_time")
    if st:
        try:
            n = dt.datetime.fromisoformat(str(st))
            return n.hour * 60 + n.minute
        except Exception:
            pass
    return bj_now().hour * 60 + bj_now().minute


def _norm_phase(phase: Optional[Dict[str, Any]], now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """把 server.market_phase 输出补齐为编排层所需字段；未传则自行推算。"""
    if not phase:
        return phase_of(now)
    ph = dict(phase)
    pid = ph.get("id")
    if pid not in PHASES:
        pid = phase_of(now)["id"]
        ph["id"] = pid
    ph.setdefault("label", PHASES[pid]["label"])
    ph.setdefault("today", _date(ph.get("data_date") or bj_now().date().isoformat()).isoformat())
    ph.setdefault("is_trading_day", is_trading_day(ph["today"]))
    ph.setdefault("core_date", prev_trading_day(ph["today"]))
    if not ph.get("server_time"):
        ph["server_time"] = (now or bj_now()).isoformat(timespec="seconds")
    return ph


# ---------------------------------------------------------------- 规则计算
def _domain(key: str) -> Optional[Dict[str, Any]]:
    return DOMAIN_BY_KEY.get(key)


def resolve_domain(path_or_key: str) -> Optional[str]:
    """路径或 key → 数据域 key；未知路径返回 None（不硬套规则）。"""
    if path_or_key in DOMAIN_BY_KEY:
        return path_or_key
    clean = str(path_or_key or "").split("?", 1)[0].lstrip("/")
    return PATH_DOMAIN.get(clean)


def allowed_dates(domain: Dict[str, Any], ph: Dict[str, Any]) -> List[str]:
    """该数据域在当前时段允许出现的数据日期集合（有序、去重）。"""
    t = ph["today"]
    core = ph["core_date"]
    prev = prev_trading_day(t)
    temporal = domain["temporal"]
    if temporal in ("intraday", "auction"):
        if PHASES[ph["id"]]["prev_close_only"]:
            return [core]
        return [t]
    if temporal == "scheduled":
        ready = _hhmm_min(domain.get("ready"))
        hm = _phase_now_hm(ph)
        if ready is not None and hm < ready + GRACE_MIN:
            # 时点 + 宽限前：允许上一期（标待产出）
            return [t] if prev == t else [t, prev]
        return [t]
    if temporal == "prev_day":
        allowed = [core]
        if t != core:
            allowed.append(t)
        return allowed
    # archive / reference：当日归档或跨日参考，允许今日 / core / 上一交易日
    out = [t]
    for x in (core, prev):
        if x not in out:
            out.append(x)
    return out


def _rule_text(domain: Dict[str, Any], ph: Dict[str, Any], allowed: List[str]) -> str:
    temporal = domain["temporal"]
    if temporal in ("intraday", "auction"):
        if PHASES[ph["id"]]["prev_close_only"]:
            return f"只允许上一交易日收盘 {_short(ph['core_date'])}"
        return f"必须今日 {_short(ph['today'])}"
    if temporal == "scheduled":
        ready = domain.get("ready") or "-"
        return f"今日 {ready} 前用上一期"
    return "允许 " + "/".join(_short(x) for x in allowed)


def _presentation(domain: Dict[str, Any], ph: Dict[str, Any], allowed: List[str],
                  observed: Optional[str] = None) -> str:
    temporal = domain["temporal"]
    pid = ph["id"]
    if temporal in ("intraday", "auction"):
        if PHASES[pid]["prev_close_only"]:
            return f"昨收 {_short(ph['core_date'])}（非今日）"
        if ph.get("live"):
            return "今日实时"
        if pid == "lunch":
            return "今日午间定格 11:30"
        if pid == "settle":
            return "今日 15:00 结算中"
        return "今日收盘 15:00"
    if temporal == "scheduled":
        ready = domain.get("ready") or "-"
        hm = _phase_now_hm(ph)
        rmin = _hhmm_min(domain.get("ready"))
        if rmin is not None and hm < rmin + GRACE_MIN:
            return f"待产出（{ready} 时点，沿用上一期）"
        return f"今日 {ready} 产出"
    if temporal == "prev_day":
        if domain["key"] == "prev_ladder":
            if pid in ("settle", "close"):
                return f"当日收盘梯队 {_short(ph['today'])}（供下一交易日基准）"
            return f"上一交易日梯队 {_short(ph['core_date'])}"
        return "昨日选出·今日验证"
    if temporal == "archive":
        return f"今日归档 {_short(ph['core_date'])}"
    # reference
    obs = observed or ph["core_date"]
    old = observed and observed not in allowed
    return f"参考 {_short(obs)}" + ("（较旧）" if old else "")


def judge(path_or_key: str, data_date: Optional[str], phase: Dict[str, Any]) -> Dict[str, Any]:
    """判定某数据日期在当前时段是否允许；返回判定明细（不修改任何状态）。"""
    ph = _norm_phase(phase)
    key = resolve_domain(path_or_key)
    dom = _domain(key) if key else None
    if dom is None:
        dd = ph["data_date"]
        return {"domain": key, "label": None, "allowed": [dd], "blocked": False,
                "display_date": ph["data_date"], "phase_id": ph["id"],
                "presentation": f"{ph['label']}口径", "data_rule": f"应展示 {dd}",
                "rule": f"应展示 {dd}"}
    allowed = allowed_dates(dom, ph)
    dd = _norm_date(data_date) or ph["data_date"]
    blocked = bool(dd not in allowed and dom["temporal"] != "reference")
    return {
        "domain": key, "label": dom["label"], "allowed": allowed, "blocked": blocked,
        "data_date": dd, "display_date": ph["data_date"], "phase_id": ph["id"],
        "presentation": _presentation(dom, ph, allowed, dd),
        "rule": _rule_text(dom, ph, allowed),
    }


def presentation_for(path: str, phase: Dict[str, Any],
                     data_date: Optional[str] = None) -> Dict[str, Any]:
    """给 _data_tag 补充时段口径字段（M-19 接入点）。

    返回 phase_id / display_date / presentation / data_rule / allowed / blocked /
    prev_day_blocked；旧日期被拦截时 blocked=True（调用方据此置 is_current=False）。
    """
    ph = _norm_phase(phase)
    j = judge(path, data_date if data_date is not None else ph["data_date"], ph)
    return {
        "phase_id": ph["id"],
        "display_date": ph["data_date"],
        "presentation": j["presentation"],
        "data_rule": j["rule"],
        "domain": j["domain"],
        "allowed": j["allowed"],
        "blocked": bool(j["blocked"]),
        "prev_day_blocked": bool(j["blocked"]),
    }


# ---------------------------------------------------------------- 审计
def _read_json(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _zz_snapshot(phase: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """只读当日 zzshare 快照（日期必须等于应展示日、无 errors、涨停池非空）。"""
    ymd = str(phase["data_date"]).replace("-", "")
    p = os.path.join(ZZ_DIR, f"{ymd}.json")
    snap = _read_json(p)
    if not snap or str(snap.get("date")) != str(phase["data_date"]):
        return None
    if snap.get("errors"):
        return None
    if not (snap.get("datasets") or {}).get("uplimit_stocks"):
        return None
    return snap


def _fallback_observed(key: str) -> Optional[Tuple[str, str]]:
    """无 gate/zzshare 时从本地快照文件读取观测日期 → (date, 来源说明)。"""
    if key not in FALLBACK_FILES:
        return None
    sub, (fname, field) = FALLBACK_FILES[key]
    if sub == "APP_DATA":
        base = os.path.join(BASE_DIR, "data")
    elif sub == "AUTOGEN":
        base = os.path.join(SNAP_DIR, "autogen")
    elif sub == "MIRROR":
        base = os.path.join(SNAP_DIR, "mirror")
    else:
        base = os.path.join(SNAP_DIR, sub)
    d = _read_json(os.path.join(base, fname))
    if not d:
        return None
    v = _norm_date(d.get(field))
    if not v:
        return None
    return v, f"本地快照 {sub}/{fname}"


def audit_now(phase: Optional[Dict[str, Any]] = None, gate: Optional[Dict[str, Any]] = None,
              now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """逐数据域审计当前实际观测到的数据日期，标记 yesterday-today 混用并给出结论。

    gate: 云端（或同步定格/zzshare 保真）的 /api/ext/date-gate 报告；
          提供时以其 sources 的逐块日期为第一观测来源，否则回退 zzshare 当日快照 / 本地快照文件。
    """
    ph = _norm_phase(phase, now)
    hm = _phase_now_hm(ph)

    # 旧同步 date-gate（expected_date < 当日）只作历史归档参考，不得覆盖当日可写层产出
    stale_gate = isinstance(gate, dict) and bool(
        gate.get("expected_date") and _norm_date(gate.get("expected_date")) != ph["data_date"])
    gate_map: Dict[str, Dict[str, Any]] = {}
    if isinstance(gate, dict) and not stale_gate:
        for src in gate.get("sources") or []:
            if not isinstance(src, dict):
                continue
            dk = GATE_KEY_TO_DOMAIN.get(str(src.get("key")))
            if dk and dk not in gate_map and src.get("date"):
                gate_map[dk] = src

    snap = _zz_snapshot(ph)
    snap_date = _norm_date(snap.get("date")) if snap else None

    rows: List[Dict[str, Any]] = []
    blocked_rows: List[Dict[str, Any]] = []
    for dom in DOMAINS:
        key = dom["key"]
        allowed = allowed_dates(dom, ph)
        rule = _rule_text(dom, ph, allowed)
        expected = ph["data_date"]

        if dom["cls"] == "local":
            rows.append({
                "key": key, "label": dom["label"], "status": "local", "expected": expected,
                "allowed": [], "blocked": False,
                "presentation": _presentation(dom, ph, allowed),
                "note": "本地直连行情（L0），不落快照；不在快照审计范围",
                "observed_from": "L0 腾讯行情", "observed_date": None,
            })
            continue

        observed, src_label = None, "无本地快照"
        if not stale_gate and key in gate_map:
            observed = _norm_date(gate_map[key].get("date"))
            src_label = f"云端核验 {gate_map[key].get('label') or key}"
        # 当日可写层 / 当日本地引擎优先于任何旧同步归档
        if observed is None and key in OBS_CANDIDATES:
            for rel, field in OBS_CANDIDATES[key]:
                doc = _read_json(os.path.join(BASE_DIR, rel))
                if doc:
                    v = _norm_date(doc.get(field))
                    if v:
                        observed, src_label = v, f"当日可写层 {rel}"
                        break
        if observed is None and snap is not None and key in ZZ_DOMAINS:
            observed, src_label = snap_date, "zzshare 当日快照（live）"
        # 旧 gate 只用于隔离旧目录归档，不覆盖上面已读到的当日层
        if observed is None and stale_gate and key in gate_map:
            observed = _norm_date(gate_map[key].get("date"))
            src_label = f"历史归档（已隔离）{gate_map[key].get('label') or key}"
        if observed is None:
            fb = _fallback_observed(key)
            if fb:
                observed, src_label = fb

        if observed is None:
            rows.append({
                "key": key, "label": dom["label"], "status": "unobserved", "expected": expected,
                "allowed": allowed, "blocked": False,
                "presentation": "无本地快照（由云端接口提供）",
                "note": "该数据域由云端接口直接提供，本地无快照可审计",
                "observed_from": src_label, "observed_date": None,
            })
            continue

        temporal = dom["temporal"]
        blocked = False
        if temporal == "reference" and observed not in allowed:
            # 跨日参考类允许引用最近一期；较旧仅提示，不按行情错配拦截
            status = "old_reference"
            note = "宏观/新闻为跨日参考，允许引用最近一期；较旧仅提示，不按行情错配拦截"
            pres = f"参考 {_short(observed)}（较旧）"
        elif observed not in allowed:
            if temporal == "scheduled":
                ready = _hhmm_min(dom.get("ready"))
                if ready is not None and hm < ready + GRACE_MIN:
                    status = "not_yet"
                    note = "时点未到，沿用上一期并显式标注待产出"
                    pres = _presentation(dom, ph, allowed, observed)
                else:
                    status = "stale"
                    blocked = True
                    note = (f"数据日期 {observed} 不在当前时段允许集合 {allowed}，"
                            "仅隔离本数据域对应目录源，不得标实时/当前，不阻断其它平台当日产出")
                    pres = f"已拦截：旧数据 {observed}"
            elif temporal == "prev_day" and observed in (ph["core_date"], ph["today"], prev_trading_day(ph["today"])):
                status = "prev_close"
                note = "上一交易日基准"
                pres = _presentation(dom, ph, allowed, observed)
            else:
                status = "stale"
                blocked = True
                note = (f"数据日期 {observed} 早于允许日期 {allowed}，"
                        "仅隔离本数据域对应目录源，不得标实时/当前，不阻断其它平台当日产出")
                pres = f"已拦截：旧数据 {observed}"
        else:
            if temporal in ("intraday", "auction"):
                if PHASES[ph["id"]]["prev_close_only"]:
                    status = "prev_close"
                    note = "昨收（非今日）"
                elif ph.get("live"):
                    status = "today"
                    note = "盘中实时"
                else:
                    status = "today_frozen"
                    note = "收盘定格"
            elif temporal == "scheduled":
                if observed != ph["today"]:
                    status = "not_yet"
                    note = "今日未产出，沿用上一期并标注待产出"
                else:
                    status = "today"
                    note = "今日已产出"
            elif temporal == "prev_day":
                status = "prev_close"
                note = ("当日收盘梯队已切换为下一交易日基准" if (key == "prev_ladder" and ph["id"] in ("settle", "close"))
                        else "上一交易日基准")
            else:  # archive
                status = "ok"
                note = "当日归档"
            pres = _presentation(dom, ph, allowed, observed)

        row = {
            "key": key, "label": dom["label"], "status": status, "expected": expected,
            "allowed": allowed, "blocked": bool(blocked), "presentation": pres,
            "note": note, "observed_from": src_label, "observed_date": observed,
        }
        rows.append(row)
        if blocked:
            blocked_rows.append({"key": key, "label": dom["label"], "status": status,
                                 "observed_date": observed, "allowed": allowed,
                                 "expected": expected, "note": note})

    statuses: Dict[str, int] = {}
    for r in rows:
        statuses[r["status"]] = statuses.get(r["status"], 0) + 1
    local_n = statuses.get("local", 0)
    unobs_n = statuses.get("unobserved", 0)
    blocked_n = len(blocked_rows)
    total = len(rows)
    ok_n = total - local_n - unobs_n - blocked_n
    summary = {
        "total": total, "ok": ok_n,
        "prev_close_ok": statuses.get("prev_close", 0),
        "not_yet": statuses.get("not_yet", 0),
        "local_live": local_n, "unobserved": unobs_n,
        "blocked": blocked_n, "statuses": statuses,
    }
    verdict = ("无昨日数据今日呈现" if blocked_n == 0 else
               f"存在昨日数据今日呈现：{blocked_n} 项已拦截（" +
               "、".join(x["label"] for x in blocked_rows[:6]) + "）")
    return {
        "ok": True,
        "checked_at": ph.get("server_time"),
        "phase_id": ph["id"], "phase_label": ph["label"],
        "today": ph["today"], "display_date": ph["data_date"], "core_date": ph["core_date"],
        "zzshare_snapshot": ({"date": snap.get("date"), "generated_at": snap.get("generated_at"),
                              "path": os.path.join(ZZ_DIR, f"{str(ph['data_date']).replace('-', '')}.json"),
                              "live": True} if snap else None),
        "summary": summary, "blocked": blocked_rows, "rows": rows, "verdict": verdict,
    }


def prev_day_guard(audit: Dict[str, Any]) -> Dict[str, Any]:
    """把审计 blocked 行汇总为契约的 prev_day_guard（硬拦截结果）。"""
    blocked = list((audit or {}).get("blocked") or [])
    return {
        "triggered": bool(blocked),
        "count": len(blocked),
        "items": blocked,
        "verdict": ("无昨日数据今日呈现" if not blocked else
                    f"拦截 {len(blocked)} 项昨日数据今日呈现"),
    }


# ---------------------------------------------------------------- 计划输出
def plan(phase: Optional[Dict[str, Any]] = None, gate: Optional[Dict[str, Any]] = None,
         now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """生成 /api/ext/session-plan 的完整响应（与线上字段同口径）。"""
    ph = _norm_phase(phase, now)
    meta = PHASES[ph["id"]]
    allowed_by_key: Dict[str, List[str]] = {}
    domains_out: List[Dict[str, Any]] = []
    for dom in DOMAINS:
        allowed = allowed_dates(dom, ph)
        allowed_by_key[dom["key"]] = allowed
        rule = _rule_text(dom, ph, allowed)
        allow_realtime = bool(ph.get("live") and dom["temporal"] in ("intraday", "auction")
                              and dom["cls"] in ("local", "zzshare_primary", "cloud_primary")
                              and not meta["prev_close_only"])
        if dom["temporal"] in ("intraday", "auction"):
            display = "昨收（非今日）" if meta["prev_close_only"] else "今日"
        else:
            display = "按产出时点"
        domains_out.append({
            "key": dom["key"], "label": dom["label"], "cls": dom["cls"],
            "temporal": dom["temporal"], "primary": dom["primary"], "backup": dom["backup"],
            "ready": dom["ready"], "expect": ph["data_date"], "rule": rule,
            "allow_realtime": allow_realtime, "display": display,
        })
    aud = audit_now(ph, gate)
    return {
        "ok": True,
        "generated_at": ph.get("server_time"),
        "phase_id": ph["id"], "phase_label": ph["label"],
        "window": meta["window"], "live": bool(ph.get("live")),
        "is_trading_day": bool(ph.get("is_trading_day")),
        "today": ph["today"], "display_date": ph["data_date"], "core_date": ph["core_date"],
        "clock": ph.get("clock"), "next_update": ph.get("next_update"),
        "expect": meta["expect"], "note": meta["note"],
        "guard": GUARD, "domains": domains_out,
        "source_classes": SOURCE_CLASSES,
        "audit": aud, "audit_summary": aud["summary"],
        "audit_blocked": aud["blocked"], "verdict": aud["verdict"],
    }


def plan_summary(phase: Optional[Dict[str, Any]] = None, gate: Optional[Dict[str, Any]] = None,
                 now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """给 /api/ext/data-sources 的轻量摘要（不含 16 域明细）。"""
    ph = _norm_phase(phase, now)
    meta = PHASES[ph["id"]]
    sp = plan(ph, gate, now)
    return {
        "phase": {"id": ph["id"], "label": ph["label"], "window": meta["window"],
                  "expect": meta["expect"], "display_date": ph["data_date"],
                  "clock": ph.get("clock")},
        "summary": sp["audit_summary"],
        "blocked": sp["audit_blocked"],
        "verdict": sp["verdict"],
        "audit_url": "/api/ext/session-plan",
    }


# ---------------------------------------------------------------- 自检
def _assert_phase(iso: str, pid: str, dd: str) -> Dict[str, Any]:
    p = phase_of(dt.datetime.fromisoformat(iso))
    assert p["id"] == pid and p["data_date"] == dd, (iso, p["id"], p["data_date"], pid, dd)
    assert PHASES[p["id"]]["expect"] in ("today", "prev_close")
    return p


def self_test() -> None:
    # 1) 10 个时段全覆盖（含休市）
    p_pre = _assert_phase("2026-12-24T08:30:00+08:00", "pre", "2026-12-23")
    _assert_phase("2026-12-24T09:18:00+08:00", "auction", "2026-12-23")
    _assert_phase("2026-12-24T09:27:00+08:00", "preopen", "2026-12-23")
    _assert_phase("2026-12-24T10:00:00+08:00", "am", "2026-12-24")
    _assert_phase("2026-12-24T12:00:00+08:00", "lunch", "2026-12-24")
    _assert_phase("2026-12-24T14:00:00+08:00", "pm", "2026-12-24")
    _assert_phase("2026-12-24T14:58:00+08:00", "close_auction", "2026-12-24")
    _assert_phase("2026-12-24T15:05:00+08:00", "settle", "2026-12-24")
    p_close = _assert_phase("2026-12-24T20:30:00+08:00", "close", "2026-12-24")
    p_closed = _assert_phase("2026-12-26T10:00:00+08:00", "closed", "2026-12-25")
    assert len(PHASES) == 10 and len(DOMAINS) == 16
    assert p_close["core_date"] == "2026-12-24" and p_pre["core_date"] == "2026-12-23"
    assert p_pre["frozen"] is True and p_pre["live"] is False

    # 2) 盘前/竞价只允许上一交易日收盘；开盘后只允许当日
    for pid in ("pre", "auction", "preopen", "closed"):
        ph = phase_of(dt.datetime.fromisoformat("2026-12-24T09:20:00+08:00")) if pid != "closed" else p_closed
        ph = dict(ph)
        if pid != "closed":
            ph["id"] = pid
        a = allowed_dates(DOMAIN_BY_KEY["ztpool"], ph)
        assert a == [ph["core_date"]], (pid, a)
        # 当日数据在该时段不被允许（盘前不能把旧行情标今日）
        j = judge("api/ext/ztpool.json", "2026-12-24", ph)
        assert j["blocked"] is True and j["allowed"] == [ph["core_date"]]
        # 上一交易日收盘被允许且标「昨收」
        j2 = judge("api/ext/ztpool.json", ph["core_date"], ph)
        assert j2["blocked"] is False and "昨收" in j2["presentation"]
    ph_am = phase_of(dt.datetime.fromisoformat("2026-12-24T10:00:00+08:00"))
    j_old = judge("data/web_hot.json", "2026-12-23", ph_am)
    assert j_old["blocked"] is True and j_old["allowed"] == ["2026-12-24"]
    j_ok = judge("data/web_hot.json", "2026-12-24", ph_am)
    assert j_ok["blocked"] is False and "实时" in j_ok["presentation"]

    # 3) 定时产出：时点+宽限前允许上一期标待产出；宽限后旧数据被拦截
    ph_early = phase_of(dt.datetime.fromisoformat("2026-12-24T09:40:00+08:00"))  # pick945 09:45 前
    a_early = allowed_dates(DOMAIN_BY_KEY["pick945"], ph_early)
    assert "2026-12-23" in a_early and "2026-12-24" in a_early, a_early
    assert judge("data/pick945.json", "2026-12-23", ph_early)["blocked"] is False
    assert "待产出" in judge("data/pick945.json", "2026-12-23", ph_early)["presentation"]
    ph_late = phase_of(dt.datetime.fromisoformat("2026-12-24T10:30:00+08:00"))  # 09:45+30 后
    assert allowed_dates(DOMAIN_BY_KEY["pick945"], ph_late) == ["2026-12-24"]
    j_late = judge("data/pick945.json", "2026-12-23", ph_late)
    assert j_late["blocked"] is True

    # 4) prev_ladder / 昨日选出今日验证 按设计允许 core_date；macro 旧参考仅提示不拦截
    ph_am2 = phase_of(dt.datetime.fromisoformat("2026-12-24T10:00:00+08:00"))
    assert "2026-12-23" in allowed_dates(DOMAIN_BY_KEY["prev_ladder"], ph_am2)
    assert "2026-12-23" in allowed_dates(DOMAIN_BY_KEY["top5_verify"], ph_am2)
    assert judge("data/prev_ladder.json", "2026-12-23", ph_am2)["blocked"] is False
    assert judge("api/ext_macro.json", "2026-12-14", p_close)["blocked"] is False

    # 5) presentation_for 输出字段齐全，旧日期被拦截时 prev_day_blocked=True
    pf = presentation_for("data/pick1315.json", p_close, "2026-12-22")
    for k in ("phase_id", "display_date", "presentation", "data_rule", "blocked", "prev_day_blocked"):
        assert k in pf, k
    assert pf["phase_id"] == "close" and pf["display_date"] == "2026-12-24"
    assert pf["blocked"] is True and pf["prev_day_blocked"] is True
    pf_ok = presentation_for("data/pick1315.json", p_close, "2026-12-24")
    assert pf_ok["blocked"] is False and pf_ok["data_rule"]

    # 6) audit_now / plan 结构自检（不依赖外网；当前可能无 gate 也能给出结构）
    aud = audit_now(p_close, None)
    assert aud["ok"] and aud["summary"]["total"] == 16
    assert len(aud["rows"]) == 16 and len(aud["blocked"]) == aud["summary"]["blocked"]
    sum_status = sum((aud["summary"]["statuses"] or {}).values())
    assert sum_status == 16, aud["summary"]
    assert isinstance(aud["verdict"], str) and aud["verdict"]
    g = prev_day_guard(aud)
    assert g["triggered"] == bool(aud["blocked"]) and g["count"] == len(aud["blocked"])
    sp = plan(p_close, None)
    for k in ("ok", "generated_at", "phase_id", "phase_label", "window", "live",
              "is_trading_day", "today", "display_date", "core_date", "clock",
              "next_update", "expect", "note", "guard", "domains", "source_classes",
              "audit", "audit_summary", "audit_blocked", "verdict"):
        assert k in sp, k
    assert len(sp["domains"]) == 16 and all("rule" in d and "display" in d for d in sp["domains"])
    # 6b) 注入 gate 报告时以 gate 日期为观测
    gate = {"sources": [{"key": "ztpool", "label": "东财涨停池", "date": "2026-12-24", "status": "ok"}]}
    aud_g = audit_now(p_close, gate)
    row = [r for r in aud_g["rows"] if r["key"] == "ztpool"][0]
    assert row["observed_date"] == "2026-12-24" and row["status"] == "today_frozen" and not row["blocked"]

    # 7) 存在旧数据注入时审计必须 blocked
    ph_fake = dict(p_close, server_time="2026-12-24T20:30:00+08:00")
    gate_old = {"sources": [{"key": "ztpool", "label": "东财涨停池", "date": "2026-12-23", "status": "stale"}]}
    aud_old = audit_now(ph_fake, gate_old)
    row_old = [r for r in aud_old["rows"] if r["key"] == "ztpool"][0]
    assert row_old["blocked"] is True and row_old["status"] == "stale"
    assert aud_old["summary"]["blocked"] >= 1 and prev_day_guard(aud_old)["triggered"] is True

    print("session_plan self-test OK: 10 phases, 16 domains, prev-close-only, scheduled grace, "
          "prev_day allowance, reference exempt, stale blocked, plan/audit structure")


if __name__ == "__main__":
    self_test()
