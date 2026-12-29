# -*- coding: utf-8 -*-
"""数据端分层路由策略与统计（M-20261224-17 / M-20261224-21 补回）。

定位：把「每个数据路径走哪一层（本地 / zzshare 当日快照 / 云端优先 / 云端独有）、
TTL / 冻结 TTL / 宽限期 / 是否允许 zzshare 兜底」集中成一张表，并提供轻量计数器
供 /api/ext/data-sources 如实展示（只统计、不伪造命中）。

分层（与前端与 server.cloud_first 的取数顺序一致）：
  L0 本地直算/腾讯行情（不占网关）
  L1 zzshare 当日快照（本地数据仓，盘中每 4 分钟刷新）
  L2 云端网关（云端优先/独有接口）
  L3 收盘定格快照（最后兜底，逐级标注 source=frozen_snapshot）
"""
from __future__ import annotations

import threading
from typing import Any, Dict, Optional

CLASS_LOCAL = "local"
CLASS_ZZ_PRIMARY = "zzshare_primary"
CLASS_CLOUD_PRIMARY = "cloud_primary"
CLASS_CLOUD_ONLY = "cloud_only"

CLASS_DEFAULTS: Dict[str, Dict[str, Any]] = {
    CLASS_LOCAL:         {"ttl": 5.0,   "frozen_ttl": 5.0,   "grace": 0.0,    "allow_zzshare": False},
    CLASS_ZZ_PRIMARY:    {"ttl": 30.0,  "frozen_ttl": 300.0, "grace": 1800.0, "allow_zzshare": True},
    CLASS_CLOUD_PRIMARY: {"ttl": 60.0,  "frozen_ttl": 300.0, "grace": 1800.0, "allow_zzshare": True},
    CLASS_CLOUD_ONLY:    {"ttl": 120.0, "frozen_ttl": 300.0, "grace": 1800.0, "allow_zzshare": False},
}

# 逐路径显式策略；未列出的路径按前缀/默认策略推断
ROUTES: Dict[str, Dict[str, Any]] = {
    # M-21：连板延续（zzshare 当日涨停池派生兜底）与昨日梯队派生
    "data/api_continue.json": {"cls": CLASS_CLOUD_PRIMARY, "ttl": 60.0, "frozen_ttl": 300.0,
                               "grace": 1800.0, "allow_zzshare": True},
    "data/prev_ladder.json": {"cls": CLASS_CLOUD_PRIMARY, "ttl": 60.0, "frozen_ttl": 300.0,
                              "grace": 1800.0, "allow_zzshare": True},
    "api/ext/ztpool.json": {"cls": CLASS_CLOUD_PRIMARY, "ttl": 30.0, "frozen_ttl": 300.0,
                            "grace": 1800.0, "allow_zzshare": True},
    "data/api_theme.json": {"cls": CLASS_ZZ_PRIMARY, "ttl": 30.0, "frozen_ttl": 300.0,
                            "grace": 1800.0, "allow_zzshare": True},
    "data/web_hot.json": {"cls": CLASS_ZZ_PRIMARY, "ttl": 30.0, "frozen_ttl": 300.0,
                          "grace": 1800.0, "allow_zzshare": True},
    "api/ext/aiboost.json": {"cls": CLASS_ZZ_PRIMARY, "ttl": 30.0, "frozen_ttl": 300.0,
                             "grace": 1800.0, "allow_zzshare": True},
    "data/pick945.json": {"cls": CLASS_CLOUD_PRIMARY, "ttl": 60.0, "frozen_ttl": 300.0,
                          "grace": 1800.0, "allow_zzshare": True},
    "data/pick1315.json": {"cls": CLASS_CLOUD_PRIMARY, "ttl": 60.0, "frozen_ttl": 300.0,
                           "grace": 1800.0, "allow_zzshare": True},
    "data/eod_latest.json": {"cls": CLASS_CLOUD_ONLY, "ttl": 120.0, "frozen_ttl": 300.0,
                             "grace": 1800.0, "allow_zzshare": False},
    "data/top5_fundflow.json": {"cls": CLASS_CLOUD_ONLY, "ttl": 120.0, "frozen_ttl": 300.0,
                                "grace": 1800.0, "allow_zzshare": False},
    "api/ext/macro.json": {"cls": CLASS_CLOUD_ONLY, "ttl": 120.0, "frozen_ttl": 300.0,
                           "grace": 1800.0, "allow_zzshare": False},
}

GOVERNANCE = {
    "rate_per_sec": 3.0, "burst": 10.0, "max_concurrency": 3,
    "min_path_interval": 1.0, "base_cooldown": 20.0, "max_cooldown": 300.0,
}

DESIGN = {
    "layers": [
        "L0 本地直算/腾讯行情（不占网关）",
        "L1 zzshare 当日快照（本地数据仓，盘中每 4 分钟刷新）",
        "L2 云端网关（令牌桶 + 并发上限 + single-flight 受控代理）",
        "L3 收盘定格快照（最后兜底）",
    ],
    "classes": {
        CLASS_ZZ_PRIMARY: "当日 zzshare 全量可供给且云端常滞后：当日快照直接主供，云端每 5 分钟低频探测，有当日数据自动切回",
        CLASS_CLOUD_PRIMARY: "云端字段/模型更全：云端优先；限频/过期/未产出时 zzshare 当日保真接管",
        CLASS_CLOUD_ONLY: "云端独有：新鲜缓存 → 宽限期缓存(SWR) → 当日 last-good → 收盘定格（逐级标注）",
        CLASS_LOCAL: "本地直连行情（腾讯 L0），不占网关、不落快照",
    },
    "governance": GOVERNANCE,
}

_LOCK = threading.RLock()
_STATS: Dict[str, int] = {
    "upstream_calls": 0, "cache_hit": 0, "swr": 0, "lastgood": 0,
    "zz_primary": 0, "zz_fallback": 0, "throttled": 0, "singleflight_join": 0,
}


def bump(name: str, n: int = 1) -> None:
    """计数器自增（未知名称忽略，不抛异常）。"""
    if name not in _STATS:
        return
    with _LOCK:
        _STATS[name] += int(n)


def reset_stats() -> None:
    with _LOCK:
        for k in _STATS:
            _STATS[k] = 0


def policy(path: str) -> Dict[str, Any]:
    """返回某路径的路由策略（含 cls / ttl / frozen_ttl / grace / allow_zzshare）。"""
    clean = str(path or "").split("?", 1)[0].lstrip("/")
    if clean.startswith("api/"):
        # 旧式 /api/* 别名与 data/* 同源
        pass
    route = ROUTES.get(clean)
    if route is None:
        cls = CLASS_CLOUD_ONLY
        if clean.startswith("data/") and clean not in ("data/eod_latest.json", "data/top5_fundflow.json"):
            cls = CLASS_ZZ_PRIMARY
        route = {"cls": cls}
    out = dict(CLASS_DEFAULTS.get(route["cls"], CLASS_DEFAULTS[CLASS_CLOUD_ONLY]))
    out.update({k: v for k, v in route.items() if k != "cls"})
    out["cls"] = route["cls"]
    out["path"] = clean
    return out


def stats_snapshot(throttle_count: int = 0, cooldown_left: float = 0.0,
                   cloud_alive: bool = True) -> Dict[str, Any]:
    with _LOCK:
        out = dict(_STATS)
    out["throttled"] = max(int(throttle_count or 0), 0)
    out["cooldown_left"] = round(max(0.0, float(cooldown_left or 0.0)), 1)
    out["cloud_alive"] = bool(cloud_alive)
    return out


def sources_report(phase: Dict[str, Any], session_plan_summary: Dict[str, Any],
                   zzshare_meta: Optional[Dict[str, Any]] = None,
                   cloud_alive: bool = True, throttle_state: Optional[Dict[str, Any]] = None,
                   cooldown_left: float = 0.0) -> Dict[str, Any]:
    """组装 /api/ext/data-sources 响应（只读展示策略与计数，绝不伪造）。"""
    th = throttle_state or {}
    stats = stats_snapshot(th.get("count", 0), cooldown_left, cloud_alive)
    router_block = {k: stats[k] for k in ("upstream_calls", "cache_hit", "swr", "lastgood",
                                          "zz_primary", "zz_fallback", "throttled",
                                          "cooldown_left", "singleflight_join")}
    return {
        "ok": True,
        "design": DESIGN,
        "router": router_block,
        "router_detail": {"routes": ROUTES, "defaults": CLASS_DEFAULTS,
                          "governance": GOVERNANCE, "class_of": "policy()"},
        "zzshare": zzshare_meta or {},
        "cloud": {"alive": bool(cloud_alive), "throttle": th,
                  "retry_in": round(max(0.0, float(cooldown_left or 0.0)), 1)},
        "session_plan": session_plan_summary,
    }


def self_test() -> None:
    p = policy("data/api_continue.json")
    assert p["cls"] == CLASS_CLOUD_PRIMARY
    assert p["ttl"] == 60.0 and p["frozen_ttl"] == 300.0
    assert p["grace"] == 1800.0 and p["allow_zzshare"] is True
    assert policy("data/pick945.json")["cls"] == CLASS_CLOUD_PRIMARY
    assert policy("data/api_theme.json")["cls"] == CLASS_ZZ_PRIMARY
    assert policy("data/eod_latest.json")["cls"] == CLASS_CLOUD_ONLY
    assert policy("data/eod_latest.json")["allow_zzshare"] is False
    reset_stats(); bump("cache_hit", 2); bump("zz_fallback", 1); bump("unknown", 5)
    rep = sources_report({"data_date": "2026-12-24"}, {"phase": {"id": "close"}},
                         {"snapshot": {"ok": True}}, True, {"count": 3}, 12.5)
    assert rep["ok"] and rep["router"]["cache_hit"] == 2 and rep["router"]["zz_fallback"] == 1
    assert rep["router"]["throttled"] == 3 and rep["cloud"]["retry_in"] == 12.5
    assert rep["session_plan"]["phase"]["id"] == "close"
    reset_stats()
    print("data_router self-test OK")


if __name__ == "__main__":
    self_test()
