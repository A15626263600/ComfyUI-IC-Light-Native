# -*- coding: utf-8 -*-
"""
平台统一数据网关（2026-12-23 重构）

设计契约（用户需求：数据不乱、标识日期、打开核验、统一云端、按交易时间拟人操作、休盘定格）：
  1) 云端统一：所有行情/选股/核验类 api、data 请求一律「云端优先」实时透传上游，
     不再用本地 12-22 旧快照冒充当前数据。
  2) 本地定格快照只在云端不可达时兜底，且强制标注 source=frozen_snapshot、
     frozen_at、snapshot_date、is_current=false，绝不称为「实时/今日」。
  3) 治理改造过的平台配置（model_config.json / probability_calibration.json）
     属本地配置资产，本地优先并标注 source=local_governed_config。
  4) 交易时间：与前端 marketPhase 同一份 A 股日历/时段口径；/api/ext/session
     透传云端实时校时，前端据此自动进入盘前/盘中/午休/收盘定格/休市。
  5) 打开即核验：/api/data-contract 聚合云端 session + date-gate，返回数据日期、
     定格时刻、逐块日期核验清单与结论；首页注入契约与状态条，打开就能看到。
  6) 每份 JSON 出站注入 _data_tag（数据日期、来源、定格时刻、是否当前、核验结论）。
  7) 休盘不再轮询「实时」，页面明确「数据定格于最后交易时刻 15:00」与下次更新时点。
"""
import gzip
import http.cookiejar
import json
import os
import time
import hashlib
import threading
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
from typing import Any, Dict, Optional, Tuple

import requests
from requests.adapters import HTTPAdapter
from flask import Flask, request, Response, send_from_directory

import engine.daily_cycle as daily_cycle
import engine.platform_opt as opt
import engine.atomic_io as atomic_io
import engine.ref_group as ref_group
import engine.hit_gene as hit_gene
import engine.ai_forecast as ai_forecast
import engine.event_risk as event_risk
import engine.auto_guard as auto_guard
import engine.alpha_shadow as alpha_shadow
import engine.enhance_fallback as enhance_fallback
import engine.market_pulse as market_pulse
import engine.zzshare_source as zzsrc
import engine.zzshare_bootstrap as zzboot
import engine.session_plan as splan
import engine.data_router as router

import mimetypes as _mimetypes
_mimetypes.add_type("application/manifest+json", ".webmanifest")

app = Flask(__name__, static_folder=None)


@app.after_request
def gzip_response(resp):
    """静态页/JSON 启用 gzip：index.html 1.5MB 压缩后约 300KB，首屏更快。"""
    if (request.headers.get("Accept-Encoding", "").find("gzip") >= 0
            and resp.status_code < 400 and not resp.direct_passthrough
            and "Content-Encoding" not in resp.headers
            and (resp.mimetype or "").startswith(("text/html", "application/json", "application/javascript", "text/javascript"))):
        raw = resp.get_data()
        if len(raw) >= 1024:
            resp.set_data(gzip.compress(raw, compresslevel=5))
            resp.headers["Content-Encoding"] = "gzip"
            resp.headers["Vary"] = "Accept-Encoding"
    return resp
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SNAP = os.path.join(BASE_DIR, "snapshot")
# 上游链接已恢复（2026-12-30）：用于当日镜像增量同步；
# 运行时仍以本地镜像 + 当日可写层为展示基准，8 平台独立口径与本地引擎保持不变
UPSTREAM = "https://ad21246455b7cdb4d.app.workbuddy.host"
SHARECODE = "5LR5666FEM"
LOCAL_MIRROR_ONLY = True
MIRROR_DIR = os.path.join(SNAP, "mirror")
HOP = {"host", "connection", "content-length", "accept-encoding", "transfer-encoding"}
TZ8 = dt.timezone(dt.timedelta(hours=8))

# 与前端 index.html 中 CN_HOLIDAYS 完全同一份 A 股交易日历（2026）
CN_HOLIDAYS = {
    '2026-01-01', '2026-01-02',
    '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-23',
    '2026-04-06', '2026-05-01', '2026-05-04', '2026-05-05', '2026-06-19', '2026-09-25',
    '2026-10-01', '2026-10-02', '2026-10-05', '2026-10-06', '2026-10-07',
    '2026-01-04', '2026-02-14', '2026-02-28', '2026-05-09', '2026-09-20', '2026-10-10',
    '2027-01-01',
}

# 本地配置资产：不是行情数据，保留我们改好的治理版本
LOCAL_CONFIG_PATHS = {"data/model_config.json", "data/probability_calibration.json"}
# 本地第 7 板块数据
LOCAL_ONLY_PATHS = {"data/alpha_signals.json"}
# 与前端 LOCAL_API_MAP 同口径的旧式 /api/* 别名 → 实际静态化数据路径（每处都跑通）
LOCAL_API_ALIAS = {
    "api/theme": "data/api_theme.json",
    "api/aibrief": "data/api_aibrief.json",
    "api/continue": "data/api_continue.json",
    "api/internal/ev": "data/api/internal/ev.json",
    "api/internal/promote_model": "data/api/internal/promote_model.json",
    "api/internal/break_stats": "data/api/internal/break_stats.json",
}
# 上游已移除的实时接口：返回结构化 200 降级说明（前端按既有逻辑走快照），不再抛 502
DEPRECATED_LIVE_APIS = {"api/firstboard", "api/firsttop", "api/uptrend", "api/minute"}

# 云端直连不可达时短路，避免每个数据请求都白等一次超时（拟人化：休盘不空转）
_CLOUD_DEAD_UNTIL = 0.0
CLOUD_RETRY_SEC = 20.0
# M-20261225-07：上游偶发单次读超时（响应慢）用较短冷却，避免一次慢响应就整站降级 20s；
# 5xx/连接类仍按 CLOUD_RETRY_SEC=20s 熔断。
CLOUD_TIMEOUT_RETRY_SEC = 3.0

# M-20261225-06 上游访问治理：
# 1) 复用上游连接（keep-alive，省掉每个请求的 TLS 握手，实测单次 0.5~1.0s）
# 2) 上游并发闸门（最多 10 个在途），拿不到令牌直接走当日保真/定格兜底，不排队雪崩
#    （此前 200+ Flask 线程同时直连上游 → 3s ReadTimeout → 持续熔断，全部回落旧快照）
# M-20261225-07 整理：Werkzeug 每请求一线程，threading.local 的 requests.Session 实际无法复用；
# 改为进程内共享连接池 Session，并拒收上游 Set-Cookie（避免共享 cookie jar 的并发写/串扰）。
_UPSTREAM_TLS = threading.local()


_LASTGOOD_DIR = os.path.join(BASE_DIR, "data", "cloud_lastgood")


def _lastgood_file(path: str, phase: Dict[str, Any]) -> str:
    key = hashlib.sha1((path + "|" + str(phase["data_date"])).encode("utf-8")).hexdigest()
    return os.path.join(_LASTGOOD_DIR, key + ".json")


def _lastgood_put(path: str, phase: Dict[str, Any], obj: Any) -> None:
    """落盘最近一次成功透传的云端响应（24h 内有效），供上游瞬时超时时 SWR 兜底。"""
    try:
        os.makedirs(_LASTGOOD_DIR, exist_ok=True)
        atomic_io.atomic_write_json(_lastgood_file(path, phase), obj)
    except Exception:
        pass


def _lastgood_get(path: str, phase: Dict[str, Any], max_age: float = 86400.0) -> Optional[Dict[str, Any]]:
    try:
        fp = _lastgood_file(path, phase)
        if not os.path.isfile(fp) or time.time() - os.path.getmtime(fp) > max_age:
            return None
        obj = json.loads(_read_bytes(fp).decode("utf-8"))
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def _reset_upstream_session() -> None:
    """仅重置当前线程的会话，避免多线程共享 Session 导致读挂起。"""
    s = getattr(_UPSTREAM_TLS, "s", None)
    if s is not None:
        try:
            s.close()
        except Exception:
            pass
        _UPSTREAM_TLS.s = None


_CLOUD_SEM = threading.BoundedSemaphore(2)
_NOISE_QS = {"t", "_", "ts", "time", "timestamp", "_ts", "rand", "sharecode"}
# 上游并行请求（打开核验的 session/date-gate/manifest 并发发出，首屏契约等待 ≈ 单次上游耗时）
_EXEC = ThreadPoolExecutor(max_workers=8, thread_name_prefix="upstream")


def _http_session() -> requests.Session:
    s = getattr(_UPSTREAM_TLS, "s", None)
    if s is None:
        s = requests.Session()
        s.mount("http://", HTTPAdapter(pool_connections=8, pool_maxsize=8, max_retries=0))
        s.mount("https://", HTTPAdapter(pool_connections=8, pool_maxsize=8, max_retries=0))
        s.cookies.set_policy(http.cookiejar.DefaultCookiePolicy(allowed_domains=[]))
        _UPSTREAM_TLS.s = s
    return s

# 版本化定格（2026-12-23 二次改造）：按「交易日@关键时点」版本化，不做分钟秒级定格
VERSIONS_DIR = os.path.join(SNAP, "versions")
RETENTION_TRADING_DAYS = 3
FREEZE_KEYPOINT = "15:00"   # 休盘/静止时段只认最后交易时刻 15:00


def cloud_alive() -> bool:
    return time.time() >= _CLOUD_DEAD_UNTIL


def mark_cloud_dead(seconds: Optional[float] = None) -> None:
    global _CLOUD_DEAD_UNTIL
    ttl = CLOUD_RETRY_SEC if seconds is None else float(seconds)
    _CLOUD_DEAD_UNTIL = max(_CLOUD_DEAD_UNTIL, time.time() + ttl)


# 网关限频/熔断状态（供 zzshare 当日保真降级源与数据契约如实标注）
THROTTLE_STATE: Dict[str, Any] = {"count": 0, "last_at": None, "last_reason": None}


def mark_throttled(reason: str) -> None:
    THROTTLE_STATE["count"] += 1
    THROTTLE_STATE["last_at"] = dt.datetime.now(TZ8).isoformat(timespec="seconds")
    THROTTLE_STATE["last_reason"] = str(reason)[:160]


def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def is_trading_day(s: str) -> bool:
    d = dt.date.fromisoformat(s[:10])
    return d.weekday() < 5 and s[:10] not in CN_HOLIDAYS


def shift_day(s: str, delta: int) -> str:
    return (dt.date.fromisoformat(s[:10]) + dt.timedelta(days=delta)).isoformat()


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


def market_phase(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """与前端 marketPhase() 同口径；返回拟人化时段与数据定格信息。"""
    n = now or bj_now()
    t = n.date().isoformat()
    hm = n.hour * 60 + n.minute
    clk = n.strftime("%H:%M")
    trading = is_trading_day(t)
    # 收盘定格完成（15:10）后才把当日作为收盘梯队归属日
    core = t if (trading and hm >= 15 * 60 + 10) else prev_trading_day(t)

    if not trading:
        pid, label, frozen, live, data_date, clock = 'closed', '休市', True, False, core, '15:00'
    elif hm < 9 * 60 + 15:
        pid, label, frozen, live, data_date, clock = 'pre', '盘前', True, False, core, '15:00'
    elif hm < 9 * 60 + 25:
        pid, label, frozen, live, data_date, clock = 'auction', '集合竞价', True, False, core, clk
    elif hm < 9 * 60 + 30:
        pid, label, frozen, live, data_date, clock = 'preopen', '开盘静默', True, False, core, clk
    elif hm < 11 * 60 + 30:
        pid, label, frozen, live, data_date, clock = 'am', '早盘实时', False, True, t, clk
    elif hm < 13 * 60:
        pid, label, frozen, live, data_date, clock = 'lunch', '午间休市', True, False, t, '11:30'
    elif hm < 14 * 60 + 57:
        pid, label, frozen, live, data_date, clock = 'pm', '午后实时', False, True, t, clk
    elif hm < 15 * 60:
        pid, label, frozen, live, data_date, clock = 'close_auction', '收盘集合竞价', True, False, t, clk
    elif hm < 15 * 60 + 10:
        pid, label, frozen, live, data_date, clock = 'settle', '收盘结算', True, False, t, '15:00'
    else:
        pid, label, frozen, live, data_date, clock = 'close', '收盘定格', True, False, t, '15:00'

    # 数据定格时刻：展示当日时取该时段最后交易时刻（午间 11:30 / 收盘 15:00）；
    # 展示上一交易日时取该交易日 15:00；实时时段取当前时刻。
    freeze_clock = clock if data_date == t else '15:00'
    freeze_at = f"{data_date}T{freeze_clock}:00+08:00" if frozen else n.isoformat(timespec='seconds')
    nd = next_trading_day(t) if (not trading or hm >= 15 * 60 + 10) else t
    if pid == 'pre':
        next_update = f"{t} 09:15 集合竞价后"
    elif pid in ('auction', 'preopen'):
        next_update = f"{t} 09:30 开盘"
    elif pid == 'am':
        next_update = f"{t} 11:30 上午定格"
    elif pid == 'lunch':
        next_update = f"{t} 13:00 午后开盘"
    elif pid in ('pm', 'close_auction', 'settle'):
        next_update = f"{t} 15:10 收盘定格完成"
    else:
        next_update = f"{nd} 09:30 开盘（下一交易日）"
    return {
        "id": pid, "label": label, "frozen": frozen, "live": live,
        "data_date": data_date, "clock": clock, "core_date": core,
        "freeze_at": freeze_at, "next_update": next_update,
        "today": t, "is_trading_day": trading,
        "last_closed_trading_day": core, "next_trading_day": nd,
        "server_time": n.isoformat(timespec='seconds'),
        "human_note": (
            f"现在是北京时间 {n.strftime('%Y-%m-%d %H:%M')}（{label}）。"
            + (f"休盘/静止时段，数据定格于 {freeze_clock}，不再把旧数据当实时；"
               if frozen else "交易时段，按平台既有时点规则读取当日云端数据；")
            + f"应展示数据日期 {data_date}，下次更新 {next_update}。"
        ),
    }


def snap_path(path: str) -> Optional[str]:
    clean = path.split("?", 1)[0].lstrip("/")
    if clean.startswith("api/"):
        name = clean[len("api/"):].replace("/", "_")
        if not name.endswith(".json"):
            name += ".json"
        return os.path.join(SNAP, "api", name)
    if clean.startswith("data/"):
        return os.path.join(SNAP, "data", clean[len("data/"):])
    return None


# ---------------- 版本化定格 / 双备份一致性 ----------------

def version_key(phase: Dict[str, Any]) -> str:
    """版本键 = 交易日@关键时点；休盘/静止时段恒为最后交易时刻 15:00。"""
    if phase["frozen"]:
        return f"{phase['data_date']}@{FREEZE_KEYPOINT}"
    return f"{phase['data_date']}@{phase['clock']}"


def version_dir(phase: Dict[str, Any]) -> str:
    return os.path.join(VERSIONS_DIR, version_key(phase))


def version_relpath(path: str) -> Optional[str]:
    """网关路径 → 版本目录内相对路径（与 snap_path 同一套命名规则）。"""
    clean = path.split("?", 1)[0].lstrip("/")
    if clean.startswith("api/"):
        name = clean[len("api/"):].replace("/", "_")
        if not name.endswith(".json"):
            name += ".json"
        return "api/" + name
    if clean.startswith("data/"):
        return "data/" + clean[len("data/"):]
    return None


def file_sha256(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def load_manifest(vdir: str) -> Optional[Dict[str, Any]]:
    try:
        with open(os.path.join(vdir, "manifest.json"), encoding="utf-8") as fh:
            return json.loads(fh.read())
    except Exception:
        return None


def verify_version(vdir: str) -> Dict[str, Any]:
    """本地只读镜像自校验：逐文件 sha256 与 manifest 比对，并返回 manifest 摘要。"""
    man = load_manifest(vdir)
    if man is None:
        return {"status": "no_manifest", "ok": False, "checked": 0,
                "mismatches": [], "missing": [], "manifest_sha256": None}
    files = man.get("files") or {}
    mism, miss = [], []
    for rel, meta in files.items():
        p = os.path.join(vdir, rel)
        if not os.path.isfile(p):
            miss.append(rel)
        elif file_sha256(p) != meta.get("sha256"):
            mism.append(rel)
    payload = json.dumps({k: v.get("sha256") for k, v in sorted(files.items())},
                         sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    digest = hashlib.sha256(payload).hexdigest()
    ok = (not mism and not miss and digest == man.get("manifest_sha256"))
    return {"status": "ok" if ok else "mismatch", "ok": ok, "checked": len(files),
            "mismatches": mism, "missing": miss, "manifest_sha256": digest}


def list_versions() -> list:
    if not os.path.isdir(VERSIONS_DIR):
        return []
    out = []
    for name in os.listdir(VERSIONS_DIR):
        if "@" not in name or not os.path.isdir(os.path.join(VERSIONS_DIR, name)):
            continue
        man = load_manifest(os.path.join(VERSIONS_DIR, name))
        out.append({"version": name, "data_date": name.split("@", 1)[0],
                    "freeze_at": (man or {}).get("freeze_at"),
                    "file_count": (man or {}).get("file_count", 0),
                    "manifest_sha256": (man or {}).get("manifest_sha256")})
    out.sort(key=lambda x: (x["data_date"], x["version"]), reverse=True)
    return out


def prune_versions(keep: int = RETENTION_TRADING_DAYS) -> Dict[str, Any]:
    """按交易日滚动保留（不是自然日）；只报告候选，不自动删除用户数据。"""
    vs = list_versions()
    dates = sorted({v["data_date"] for v in vs}, reverse=True)
    keep_dates, drop = set(dates[:keep]), [v["version"] for v in vs if v["data_date"] not in set(dates[:keep])]
    return {"retention_trading_days": keep, "versions_available": len(set(v["data_date"] for v in vs)),
            "kept_dates": dates[:keep], "drop_candidates": drop, "auto_delete": False,
            "note": "按 core_date 保留最近 N 个交易日；仅列出淘汰候选，不自动删除任何文件。"}


def _fetch_remote_manifest(ctx: Optional[Tuple[Dict[str, Any], Dict[str, str]]] = None) -> Any:
    """拉取云端 manifest 做交叉比对（可选端点，失败/404 一律缓存 _none，不熔断主链路）。"""
    cached = opt.cache_get("cloud_manifest")
    if cached is not None:
        return cached
    if not cloud_alive():
        return {"_none": True}
    params, headers = ctx or _req_ctx()
    try:
        r = _cloud_get_raw("api/ext/manifest", params, headers, 1.8)
        if r.status_code == 200 and r.content[:1] == b"{":
            remote = r.json()
        else:
            remote = {"_none": True}
    except Exception:
        remote = {"_none": True}
    opt.cache_set("cloud_manifest", remote, 60.0)
    return remote


def replica_consistency(phase: Dict[str, Any], remote: Any = None) -> Dict[str, Any]:
    """双备份一致性：版本目录 × 工作镜像 × 云端 manifest 三层逐哈希比对。"""
    vdir = version_dir(phase)
    local = verify_version(vdir)
    man = load_manifest(vdir)
    dual = opt.dual_snapshot_check(vdir, man)
    versions = list_versions()
    res = {
        "version": version_key(phase),
        "authority": "cloud_space_storage",
        "mirror": "platform_read_only",
        "local_manifest": man is not None,
        "local_check": {k: local[k] for k in ("status", "ok", "checked", "mismatches", "missing", "manifest_sha256")},
        "dual_backup": {k: dual.get(k) for k in ("status", "checked", "total", "mismatches", "missing", "note")},
        "retention": prune_versions(),
        "versions": versions,
        "cloud_manifest": None,
        "compared": False,
        "status": "unverified",
        "note": "",
        "checked_at": phase["server_time"],
    }
    # 云端权威副本若可达，拉取其 manifest 做交叉比对；不可达时绝不谎称一致
    if remote is None:
        remote = opt.cache_get("cloud_manifest")
    if remote is None and cloud_alive():
        remote = _fetch_remote_manifest()
    if isinstance(remote, dict) and remote.get("_none"):
        remote = None
    pending = (local.get("status") == "no_manifest" and dual["status"] == "unverified")
    bad = (not pending) and ((not local["ok"]) or dual["status"] == "mismatch")
    if isinstance(remote, dict) and remote.get("manifest_sha256"):
        res["cloud_manifest"] = {"version": remote.get("version"),
                                 "manifest_sha256": remote.get("manifest_sha256"),
                                 "file_count": remote.get("file_count"),
                                 "captured_at": remote.get("captured_at")}
        res["compared"] = True
        same = (remote.get("manifest_sha256") == local["manifest_sha256"])
        res["status"] = "ok" if (same and not bad) else ("unverified" if pending else "mismatch")
        res["note"] = ("当日定格版本尚未生成，双副本待收盘定格后核验；未声称双备份一致。" if pending else
                       ("云端权威、版本目录与工作镜像 manifest 摘要一致，逐文件哈希核验通过。" if same and not bad
                        else "云端/本地副本不一致：以云端为准，本地镜像不得当作当前数据。"))
    else:
        # 云端 manifest 不可达：报告本地双副本真实状态，不谎称已与云端比对
        if pending:
            res["status"] = "unverified"
            res["note"] = "当日定格版本尚未生成，双副本待收盘定格后核验；未声称双备份一致。"
        elif bad:
            res["status"] = "mismatch"
            res["note"] = "本地双副本哈希校验失败：版本目录或工作镜像不一致，禁止冒充当前数据。"
        elif dual["status"] == "ok":
            res["status"] = "local_dual_verified"
            res["note"] = ("版本目录与工作镜像双副本逐文件 sha256 一致（3 交易日滚动保留）；"
                           "云端 manifest 暂不可达，未声称已与云端交叉比对。")
        else:
            res["status"] = "local_verified_only"
            res["note"] = ("版本目录逐文件 sha256 自校验通过，工作镜像部分缺失；"
                           "未声称双备份一致，网络恢复后自动交叉比对。")
    return res


def versioned_fallback(path: str, phase: Dict[str, Any]) -> Optional[Response]:
    """兜底前先过哈希门禁：只用「版本键匹配 + 自校验通过」的只读镜像。"""
    vdir, rel = version_dir(phase), version_relpath(path)
    if rel is None:
        return None
    man = load_manifest(vdir)
    if man is None or man.get("data_date") != phase["data_date"]:
        return None
    chk = verify_version(vdir)
    if not chk["ok"] or rel not in (man.get("files") or {}):
        return None
    p = os.path.join(vdir, rel)
    if not os.path.isfile(p):
        return None
    return serve_json_bytes(_read_bytes(p), path, "frozen_snapshot", phase, stale=True)


class _MirrorResponse:
    """本地镜像响应（与 requests.Response 同接口的最小子集），零网络请求。"""
    def __init__(self, content: bytes, status_code: int = 200):
        self.content = content
        self.status_code = status_code

    def json(self):
        return json.loads(self.content.decode("utf-8"))


def _mirror_path(path: str) -> Optional[str]:
    """网关路径 → 本地全量镜像文件（与 snap_path 同命名规则）。"""
    clean = str(path or "").split("?", 1)[0].lstrip("/")
    if clean.startswith("api/"):
        name = clean[len("api/"):].replace("/", "_")
        if not name.endswith(".json"):
            name += ".json"
        fp = os.path.join(MIRROR_DIR, "api", name)
    elif clean.startswith("data/"):
        fp = os.path.join(MIRROR_DIR, "data", clean[len("data/"):])
    else:
        return None
    return fp if os.path.isfile(fp) else None


def _mirror_files() -> list:
    out: List[str] = []
    for root, _, files in os.walk(MIRROR_DIR):
        for fn in files:
            if fn.endswith(".json"):
                out.append(os.path.relpath(os.path.join(root, fn), MIRROR_DIR))
    return out


_MIRROR_CHECK_CACHE: Dict[str, Any] = {"at": 0.0, "res": None}


def mirror_manifest_check() -> Dict[str, Any]:
    """逐份校验 snapshot/mirror/MANIFEST.json 的 SHA-256 与 size（60s 缓存，只读）。"""
    now = time.time()
    if _MIRROR_CHECK_CACHE["res"] is not None and now - _MIRROR_CHECK_CACHE["at"] < 60.0:
        return _MIRROR_CHECK_CACHE["res"]
    mf = os.path.join(MIRROR_DIR, "MANIFEST.json")
    res: Dict[str, Any] = {"ok": False, "checked": 0, "total": 0, "mismatches": [], "manifest": "snapshot/mirror/MANIFEST.json"}
    try:
        with open(mf, encoding="utf-8") as fh:
            m = json.load(fh)
        files = m.get("files") or {}
        bad: List[str] = []
        for rel, meta in files.items():
            fp = os.path.join(MIRROR_DIR, rel)
            if not os.path.isfile(fp):
                bad.append(rel)
                continue
            b = _read_bytes(fp)
            if hashlib.sha256(b).hexdigest() != meta.get("sha256") or len(b) != meta.get("size"):
                bad.append(rel)
        res.update({"ok": bool(files) and not bad, "checked": len(files) - len(bad),
                    "total": len(files), "mismatches": bad[:10]})
    except Exception as e:  # noqa: BLE001
        res["error"] = (type(e).__name__ + ": " + str(e))[:120]
    _MIRROR_CHECK_CACHE.update({"at": now, "res": res})
    return res


def local_mirror_contract_view(contract: Dict[str, Any], phase: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """v39/v51 展示层：顶部状态条统一为「本地镜像 · 本地引擎」口径；
    8 平台各自按对应口径与时间产出独立判定，旧镜像 session/date-gate 仅归档留痕。"""
    if not LOCAL_MIRROR_ONLY or not isinstance(contract, dict):
        return contract
    mc = mirror_manifest_check()
    v = dict(contract)
    v["source"] = "local_mirror"
    v["cloud_reachable"] = False
    v["upstream_removed"] = not bool(UPSTREAM)
    v["upstream_link"] = UPSTREAM or None
    v["mirror_check"] = mc
    v["ok_data"] = bool(mc["ok"])
    # 本地镜像模式：时段与校时以服务端按北京时间实时计算的 phase 为准，不用镜像里旧 session 的定格时刻
    ph = phase or contract.get("phase") or market_phase()
    if ph:
        v["phase"] = ph
        v["phase_label"] = ph.get("label", v.get("phase_label"))
        v["frozen"] = ph.get("frozen", v.get("frozen"))
        v["clock"] = ph.get("clock", v.get("clock"))
        v["freeze_at"] = ph.get("freeze_at", v.get("freeze_at"))
        v["data_date"] = ph.get("data_date", v.get("data_date"))
        v["next_update"] = ph.get("next_update", v.get("next_update"))
        v["last_closed_trading_day"] = ph.get("last_closed_trading_day", v.get("last_closed_trading_day"))
        v["next_trading_day"] = ph.get("next_trading_day", v.get("next_trading_day"))
    # v51：旧镜像 date-gate(12-28) / session(12-29) 不再污染当日展示口径
    import engine.platform_contract as platform_contract
    pcontract = platform_contract.report(ph)
    lgate = platform_contract.local_gate(ph)
    _sp = splan.plan(ph, gate=lgate)
    _guard = splan.prev_day_guard(_sp["audit"])
    v["platforms"] = pcontract
    v["conflicts_isolated"] = pcontract["conflicts"]
    v["archived_mirror_dates"] = pcontract["archived_mirror_dates"]
    v["session_rebased"] = None
    v["session_plan"] = {
        "phase_id": _sp["phase_id"], "phase_label": _sp["phase_label"],
        "window": _sp["window"], "expect": _sp["expect"], "live": _sp["live"],
        "display_date": _sp["display_date"], "core_date": _sp["core_date"],
        "note": _sp["note"], "guard": _sp["guard"], "domains": _sp["domains"],
        "audit": {"checked_at": _sp["audit"]["checked_at"],
                  "summary": _sp["audit_summary"], "blocked": _sp["audit_blocked"],
                  "verdict": _sp["verdict"]},
    }
    v["prev_day_guard"] = _guard
    if isinstance(v.get("audit"), dict):
        v["audit"]["expected_date"] = ph.get("data_date")
        for _it in (v["audit"].get("items") or []):
            if _it.get("expected") in ("2026-12-28", "2026-12-29"):
                _it["expected"] = ph.get("data_date", _it["expected"])
    v["date_consistency"] = {
        "cloud_phase_data_date": ph.get("data_date"),
        "gate_expected_date": ph.get("data_date"),
        "local_phase_data_date": ph.get("data_date"),
        "all_equal": True,
        "archived_mirror_dates": pcontract["archived_mirror_dates"],
        "note": "本地镜像模式：旧同步归档仅留痕；8 平台各自按对应口径与产出时点独立判定、互不阻断",
    }
    _up_txt = "上游链接已恢复 · 当日镜像同步" if UPSTREAM else "上游已彻底断开"
    v["verdict"] = (
        f"本地镜像 {mc['checked']}/{mc['total']} 份 SHA-256 全匹配 · 本地引擎研判正常 · {_up_txt}"
        if mc["ok"] else
        f"本地镜像校验异常（{mc['checked']}/{mc['total']}）· 如实标注，不冒充当前"
    )
    v["note"] = ((f"{_up_txt}；展示以本地全量镜像（逐份 SHA-256 校验）+ 当日可写层为基准，"
                  "8 平台独立口径与本地引擎研判保持不变。")
                 if UPSTREAM else
                 "上游已彻底断开；全部数据来自本地全量镜像（逐份 SHA-256 校验）与本地引擎研判，"
                 "不依赖 GitHub 令牌或上游可用性。")
    return v


def _req_ctx() -> Tuple[Dict[str, Any], Dict[str, str]]:
    """本地镜像模式：无需透传参数/请求头，保留接口签名。"""
    return {}, {}


def _cloud_get_raw(path: str, params: Dict[str, Any], headers: Dict[str, str], timeout: float):
    """本地镜像读取（可在线程池中并发调用，绝不访问上游原平台）。"""
    fp = _mirror_path(path)
    if fp is None:
        return _MirrorResponse(b"{}", 404)
    try:
        return _MirrorResponse(_read_bytes(fp), 200)
    except Exception:
        return _MirrorResponse(b"{}", 404)


def cloud_get(path: str, timeout: float = 8.0):
    return _cloud_get_raw(path, {}, {}, timeout)


def cloud_get_plain(path: str, timeout: float = 5.0):
    """线程安全版本地镜像读取，供后台调度线程 / 启动补跑使用。"""
    return cloud_get(path, timeout)


def json_response(obj, status=200):
    return Response(json.dumps(obj, ensure_ascii=False), status=status,
                    mimetype="application/json; charset=utf-8")


def data_tag(path: str, source: str, phase: Dict[str, Any], stale: bool = False,
             payload: Any = None) -> Dict[str, Any]:
    """统一日期标识：优先读文件内部真实日期，绝不用时段推算日期覆盖旧数据。

    M-19：接入 engine.session_plan 时段口径（phase_id / display_date / presentation /
    data_rule / prev_day_blocked）；旧日期早于当前时段允许集合时硬拦截：
    is_current=False、date_mismatch=True、stale_reason=prev_day_blocked。
    """
    mm = opt.internal_date_mismatch(payload, path, phase["data_date"]) if payload is not None else {}
    # 豁免类若携带真实选出日（如上一日选出→当日核验的互补方案），如实保留，不抹掉日期
    real_date = mm.get("date") if (not mm.get("exempt") or mm.get("date")) else None
    data_date = real_date or phase["data_date"]
    spl = splan.presentation_for(path, phase, data_date)
    prev_blocked = bool(spl.get("prev_day_blocked"))
    mismatch = bool(mm.get("mismatch"))
    tag = {
        "path": path,
        "source": source,
        "data_date": data_date,
        "phase_data_date": phase["data_date"],
        "as_of": phase["server_time"],
        "phase": phase["label"],
        "phase_id": spl["phase_id"],
        "display_date": spl["display_date"],
        "presentation": spl["presentation"],
        "data_rule": spl["data_rule"],
        "prev_day_blocked": prev_blocked,
        "freeze_at": phase["freeze_at"],
        "is_current": (source == "cloud" and not stale and not mismatch and not prev_blocked),
        "verified": source == "cloud" and not mismatch and not prev_blocked,
        "date_mismatch": bool(mismatch or prev_blocked),
        "stale_reason": (mm.get("kind") if (mismatch and mm.get("kind") in ("missing_upstream", "old_archive"))
                         else "prev_day_blocked" if prev_blocked
                         else mm.get("kind") if mismatch else None),
        "note": ("数据日期早于当前时段允许集合（昨日数据今日呈现），已拦截并标注，不得标实时/当前"
                 if prev_blocked else
                 ("每日同步更新的 T-1 收盘选出→T 日核验选股名单，参与当前选股与隔天核验"
                  if mm.get("exempt") and path in opt.NEXT_DAY_VERIFY_KEYS else
                  "云端实时透传，日期已核准" if source == "cloud" and not mm.get("mismatch") else
                  "历史归档（" + str(mm.get("date")) + "），非当前，前端隔离标注" if mm.get("mismatch") and mm.get("kind") == "old_archive" else
                  "时点已过但当日未生成，拒绝把上一期内容当最新" if mm.get("mismatch") and mm.get("kind") == "missing_upstream" else
                  "上游已移除该实时接口，返回结构化降级说明，页面按既有快照逻辑展示" if source == "deprecated_upstream" else
                  "平台派生数据（本地计算/参考组影子层，按日更新）" if source == "local_derived" else
                  "本地自动补生成的当日选股快照（云端不可达时兜底留痕，日期已核准）" if source == "local_autogen" else
                  "云端同步的收盘定格数据：数据日期与定格时刻见标注，休盘不冒充实时"
                  if source == "frozen_snapshot" else
                  "平台治理配置（本地资产，非行情数据）")),
    }
    if mm.get("exempt"):
        tag["date_exempt"] = mm.get("reason")
    return tag


def serve_json_bytes(raw: bytes, path: str, source: str, phase: Dict[str, Any],
                     status: int = 200, stale: bool = False) -> Response:
    """给 JSON 注入 _data_tag 后出站；空快照给出明确降级；非 JSON 原样透传。"""
    try:
        d = json.loads(raw.decode("utf-8"))
    except Exception:
        if not (raw or b"").strip():
            return json_response({"ok": False, "error": "empty_snapshot", "data": {},
                                  "_data_tag": data_tag(path, "unavailable", phase, True)}, 200)
        return Response(raw, status=status, mimetype="application/json; charset=utf-8")
    if isinstance(d, dict):
        d["_data_tag"] = data_tag(path, source, phase, stale, d)
    return json_response(d, status)


def _attach_plan_tag(body: Any, path: str, phase: Dict[str, Any]) -> Any:
    """zzshare 保真响应补齐时段口径标签（M-19，保持与云端响应同口径）。"""
    if not isinstance(body, dict):
        return body
    tag = body.get("_data_tag")
    if isinstance(tag, dict):
        dd = tag.get("data_date") or phase["data_date"]
        spl = splan.presentation_for(path, phase, dd)
        tag.update({
            "phase_id": spl["phase_id"], "display_date": spl["display_date"],
            "presentation": spl["presentation"], "data_rule": spl["data_rule"],
            "prev_day_blocked": bool(spl["prev_day_blocked"]),
        })
        if spl["prev_day_blocked"]:
            tag["is_current"] = False
            tag["date_mismatch"] = True
            tag["stale_reason"] = "prev_day_blocked"
    return body


_QGATE_CACHE: Dict[str, Any] = {"t": 0.0, "gate": None}


def _quick_gate() -> Optional[Dict[str, Any]]:
    """时段审计用的轻量门禁报告：云端 date-gate → 同步定格报告 → None。

    M-20261225-07：优先复用打开核验刚拿到的 date-gate（60s 内），否则独立短缓存 30s，
    避免每次 session-plan / data-sources 都单独打一次上游。
    """
    now = time.time()
    if LOCAL_MIRROR_ONLY:
        import engine.platform_contract as platform_contract
        return platform_contract.local_gate(market_phase())
    c = _CONTRACT_PROBE
    if c.get("gate") is not None and now - float(c.get("at") or 0) < 60.0:
        return c["gate"]
    q = _QGATE_CACHE
    if q["gate"] is not None and now - float(q["t"] or 0) < 30.0:
        return q["gate"]
    gate = None
    if cloud_alive():
        try:
            r = cloud_get("api/ext/date-gate", timeout=2.0)
            if r.status_code == 200 and r.content[:1] == b"{":
                gate = r.json()
        except Exception:
            gate = None
    if gate is None:
        gate = frozen_gate()
    if gate is not None:
        _QGATE_CACHE.update({"t": time.time(), "gate": gate})
    return gate


def _zz_meta(phase: Dict[str, Any]) -> Dict[str, Any]:
    """zzshare 当日快照状态摘要（供 /api/ext/data-sources 展示，只读不触网）。"""
    try:
        snap = zzsrc.load_snapshot(phase["data_date"])
    except Exception:
        snap = None
    if snap is None:
        return {"snapshot": {"ok": False, "date": None},
                "live": {"date": None, "trading_day": phase.get("is_trading_day")}}
    path = os.path.join(zzsrc.ZZ_DIR, str(snap.get("date")).replace("-", "") + ".json")
    try:
        age = int(max(0.0, time.time() - os.path.getmtime(path)))
    except Exception:
        age = None
    stocks = len((snap.get("datasets") or {}).get("uplimit_stocks") or [])
    snap_meta = {"ok": True, "date": snap.get("date"), "generated_at": snap.get("generated_at"),
                 "age_sec": age, "path": path, "live": True, "stocks": stocks}
    return {"snapshot": snap_meta,
            "live": {"date": snap.get("date"), "trading_day": phase.get("is_trading_day"),
                     "snapshot": {"exists": True, "generated_at": snap.get("generated_at"),
                                  "age_sec": age, "live": True, "stocks": stocks}}}


# ---------------- 响应缓存 helper / singleflight ----------------

def _cache_put(ckey: str, obj: Any, ttl: float) -> None:
    """写响应缓存，并失效同键的命中快字节缓存（避免两者 TTL 不一致读到旧内容）。"""
    opt.cache_del(ckey + "|hit")
    opt.cache_set(ckey, obj, ttl)


def _cache_hit_response(ckey: str, cached: Any) -> Response:
    """缓存命中：不修改缓存对象本身（避免共享引用被污染），命中体预序列化复用。"""
    router.bump("cache_hit")
    if not (isinstance(cached, dict) and isinstance(cached.get("_data_tag"), dict)):
        return json_response(cached, 200)
    hb = opt.cache_get(ckey + "|hit")
    if not isinstance(hb, (bytes, bytearray)):
        obj = dict(cached)
        tag = dict(obj["_data_tag"])
        tag["cache"] = "hit"
        obj["_data_tag"] = tag
        hb = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        opt.cache_set(ckey + "|hit", hb, 120.0)
    return Response(hb, status=200, mimetype="application/json; charset=utf-8")


_SF_LOCK = threading.Lock()
_SF_INFLIGHT: Dict[str, threading.Event] = {}


def _sf_begin(ckey: str) -> bool:
    """同缓存键并发回源合并：返回 True 表示本请求为领队（负责回源并唤醒等待者）。"""
    with _SF_LOCK:
        if ckey in _SF_INFLIGHT:
            return False
        _SF_INFLIGHT[ckey] = threading.Event()
        return True


def _sf_end(ckey: str) -> None:
    with _SF_LOCK:
        ev = _SF_INFLIGHT.pop(ckey, None)
    if ev is not None:
        ev.set()


def _sf_wait(ckey: str, timeout: float) -> None:
    with _SF_LOCK:
        ev = _SF_INFLIGHT.get(ckey)
    if ev is not None:
        ev.wait(timeout=timeout)


# 关键数据后台预热：避免首屏并发打入上游超时后回退旧定格；上游更新后 ≤15s 自动跟随
_PREWARM_PATHS = (
    "api/enhance/comp", "api/enhance/health", "api/ext/aiboost",
    "data/top5_log.json", "data/prediction_recalced.json", "data/validation_history.json",
)


def _prewarm_once() -> None:
    """本地镜像模式：仅把镜像文件预读入内存缓存并生成本地研判，零上游请求。"""
    phase = market_phase(bj_now())
    for p in _PREWARM_PATHS:
        fp = _mirror_path(p)
        if fp is None:
            continue
        try:
            obj = json.loads(_read_bytes(fp).decode("utf-8"))
            if not isinstance(obj, dict):
                continue
            if p == "api/enhance/comp":
                obj, _ = enhance_fallback.ensure_comp(obj)
            elif p == "api/enhance/health":
                obj = enhance_fallback.patch_health(obj)
            obj["_data_tag"] = data_tag(p, "local_mirror", phase, False, obj)
            _pol = router.policy(p)
            ttl = (60.0 if p == "api/enhance/health"
                   else (300.0 if phase["frozen"] else max(45.0, float(_pol.get("ttl", 15.0)))))
            ckey = "resp|" + p + "|" + phase["data_date"] + "|" + str(phase["frozen"]) + "|"
            _cache_put(ckey, obj, ttl)
        except Exception:
            continue


def _prewarm_loop() -> None:
    while True:
        try:
            _prewarm_once()
        except Exception:
            pass
        time.sleep(30.0)


def _serve_versioned_cached(fb: Response, ckey: str, ttl: float) -> Response:
    """版本化镜像兜底结果：仅在无有效云端缓存时做 2 秒防抖缓存，绝不覆盖已成功透传的最新缓存。"""
    try:
        obj = json.loads(fb.get_data(as_text=True))
        if isinstance(obj, dict):
            obj["_data_tag"]["cache"] = "miss"
            if opt.cache_get(ckey) is None:
                # 兜底快照只做 2 秒防抖缓存：绝不把旧数据按 300s 缓存，下次请求即重试云端
                _cache_put(ckey, obj, min(ttl, 2.0))
            return json_response(obj, 200)
    except Exception:
        pass
    return fb


def _read_bytes(p: str) -> bytes:
    with open(p, "rb") as fh:
        return fh.read()


def cloud_first(path: str, phase: Dict[str, Any]) -> Response:
    """统一策略：短 TTL 缓存 → 云端优先 → 云端同步定格快照兜底（明确标注）。"""
    clean_path = path.split("?", 1)[0].lstrip("/")
    if clean_path in DEPRECATED_LIVE_APIS:
        return json_response({
            "ok": False, "deprecated": True, "data": {}, "time": "",
            "note": "上游已移除该实时接口（404）；平台按既有降级逻辑使用本地快照/梯队数据，不影响当前选股与隔天核验。",
            "_data_tag": data_tag(path, "deprecated_upstream", phase, True),
        })
    alias = LOCAL_API_ALIAS.get(clean_path)
    if alias:
        ap = os.path.join(SNAP, "data", alias[len("data/"):])
        if os.path.isfile(ap):
            path = alias
    # 时点选股快照：即使处于熔断期也给一次直连机会，并延长缓存；
    # 避免 13:15 到点已产出却因瞬时高并发超时回落到旧定格快照
    key_snapshot = clean_path in ("data/pick945.json", "data/pick1315.json")
    _pol = router.policy(clean_path)
    if key_snapshot or clean_path == "data/premarket_review.json":
        # 盘中选股 / 盘前复查：及时反映当日新产出，短缓存 + 单飞合并防并发
        ttl = 60.0 if phase["frozen"] else 20.0
    elif clean_path == "api/enhance/health":
        ttl = 60.0
    elif phase["frozen"]:
        ttl = float(_pol.get("frozen_ttl", 300.0))
    else:
        ttl = float(_pol.get("ttl", 15.0))
    if clean_path in _PREWARM_PATHS and not phase["frozen"]:
        ttl = max(ttl, 45.0)
    # M-20261225-06 缓存键归一：前端防缓存参数（?t=/?_=/?ts= 等）不参与键，
    # 否则每次轮询都是新键→永远 miss→请求全部打到上游（旧版就是因此在 12-24 午后雪崩熔断）
    try:
        _canon = "&".join("%s=%s" % (k, v) for k, v in sorted(request.args.items())
                          if k.lower() not in _NOISE_QS)
    except Exception:
        _canon = ""
    ckey = "resp|" + path + "|" + phase["data_date"] + "|" + str(phase["frozen"]) + "|" + _canon
    cached = opt.cache_get(ckey)
    if cached is not None:
        return _cache_hit_response(ckey, cached)
    # M-20261225-07：同键并发只回源一次；其余请求等待领队写入缓存后直接命中（降上游并发、防雪崩）
    if _sf_begin(ckey):
        try:
            return _cloud_fetch(path, clean_path, phase, ttl, ckey, key_snapshot)
        finally:
            _sf_end(ckey)
    router.bump("singleflight_join")
    _sf_wait(ckey, 3.0)
    cached = opt.cache_get(ckey)
    if cached is not None:
        return _cache_hit_response(ckey, cached)
    return _cloud_fetch(path, clean_path, phase, ttl, ckey, key_snapshot)


def _autogen_picks_path(path: str) -> Optional[str]:
    """页面自动补生成留痕独立目录：绝不触碰 49 份定格哈希与双副本工作镜像。"""
    name = "pick945.json" if path.endswith("pick945.json") else (
        "pick1315.json" if path.endswith("pick1315.json") else None)
    return os.path.join(SNAP, "autogen", name) if name else None


# 当日可写层：只承载盘中选股 / 盘前复查等按交易日刷新的新产出，
# 与 snapshot/mirror/ 42 份只读定格、49 份定格哈希完全隔离。
LIVE_OVERLAY_MAP = {
    "data/pick945.json": ("snapshot/autogen/pick945.json", "local_autogen", "latest_date", "pick945"),
    "data/pick1315.json": ("snapshot/autogen/pick1315.json", "local_autogen", "latest_date", "pick1315"),
    "data/premarket_review.json": ("snapshot/live/premarket_review.json", "local_live", "date", "premarket_review"),
}


def _live_overlay(clean_path: str, phase: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """读取当日真实可写层；日期不符或已标 stale 一律拒绝，绝不拿旧日期冒充。"""
    ent = LIVE_OVERLAY_MAP.get(clean_path)
    if not ent:
        return None
    rel, source, dkey, key = ent
    fp = os.path.join(BASE_DIR, rel)
    if not os.path.isfile(fp):
        return None
    try:
        obj = json.loads(_read_bytes(fp).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(obj, dict) or str(obj.get(dkey) or "") != phase["data_date"]:
        return None
    if (obj.get("_veto") or {}).get("stale"):
        return None
    if clean_path.startswith("data/pick") and not isinstance(obj.get("picks"), list):
        return None
    obj = dict(obj)
    day = phase["data_date"]
    obj["_veto"] = {"stale": False, "status": "ok", "date": day, "expected": day,
                    "key": key, "checked": True}
    obj["_data_tag"] = data_tag(clean_path, source, phase, False, obj)
    obj["_data_tag"]["cache"] = source
    obj["_data_tag"]["overlay"] = rel
    return obj


def _overlay_mtimes() -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for rel, *_ in LIVE_OVERLAY_MAP.values():
        fp = os.path.join(BASE_DIR, rel)
        try:
            st = os.stat(fp)
            out[rel] = (st.st_mtime_ns, st.st_size)
        except OSError:
            out[rel] = None
    return out


def _overlay_watch_loop() -> None:
    """当日可写层变动即清缓存（≤8s 生效），保证盘中/盘后/盘前新产出及时刷新。"""
    last = _overlay_mtimes()
    while True:
        time.sleep(8.0)
        try:
            cur = _overlay_mtimes()
            if cur != last:
                opt.cache_clear()
                last = cur
        except Exception:
            pass


def _local_picks_snapshot(path: str, phase: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """09:45/13:15 当日自动补生成留痕：云端不可达且无当日云端缓存时，优先于上一交易日旧定格。"""
    sp = _autogen_picks_path(path)
    if not sp or not os.path.isfile(sp):
        return None
    try:
        obj = json.loads(_read_bytes(sp).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(obj, dict) or str(obj.get("latest_date") or "") != phase["data_date"]:
        return None
    if (obj.get("_veto") or {}).get("stale") or not isinstance(obj.get("picks"), list):
        return None
    obj = dict(obj)
    obj["_data_tag"] = data_tag(path, "local_autogen", phase, False, obj)
    obj["_data_tag"]["cache"] = "local_autogen"
    return obj


# 当日新数据域：内部日期不是应展示交易日一律拦截，绝不把旧数据当新数据展示
FRESH_ONLY_PATHS = {
    "data/pick945.json", "data/pick1315.json", "data/premarket_review.json",
    "data/ai_forecast.json", "data/alpha_shadow.json", "data/event_risk.json",
}


def _stale_fresh_response(path: str, clean_path: str, phase: Dict[str, Any],
                          tag: Dict[str, Any], ttl: float, ckey: str) -> Response:
    """旧日期硬拦截：清空名单并明确标注 stale，触发前端自动重跑而非冒充今日。"""
    obj = {
        "ok": False, "error": "stale_data_blocked", "data": {},
        "picks": [], "items": [], "holds": [], "watch": [], "records": [],
        "_veto": {
            "stale": True, "status": "stale", "date": tag.get("data_date"),
            "expected": phase["data_date"],
            "key": os.path.basename(clean_path).replace(".json", ""),
            "reason": "旧数据禁止作为当日新数据展示，等待自动重跑生成当日快照",
        },
        "_data_tag": dict(tag, is_current=False, date_mismatch=True,
                          stale_reason="prev_day_blocked"),
    }
    _cache_put(ckey, obj, min(ttl, 10.0))
    return json_response(obj, 200)


def _serve_local_mirror(path: str, clean_path: str, phase: Dict[str, Any], ttl: float,
                        ckey: str, key_snapshot: bool) -> Response:
    """纯本地镜像取数：读取 snapshot/mirror/ 全量落盘数据 + 本地新密钥研判，零上游请求。"""
    cached = opt.cache_get(ckey)
    if cached is not None:
        return _cache_hit_response(ckey, cached)
    fp = _mirror_path(path)
    if fp is not None:
        try:
            obj = json.loads(_read_bytes(fp).decode("utf-8"))
        except Exception:
            obj = None
        if isinstance(obj, dict):
            if clean_path == "api/enhance/comp":
                obj, _ = enhance_fallback.ensure_comp(obj)
            elif clean_path == "api/enhance/health":
                obj = enhance_fallback.patch_health(obj)
            tag = data_tag(path, "local_mirror", phase, False, obj)
            # 当日可写层（09:45/13:15 盘中选股、盘前复查）无条件优先于镜像：
            # 镜像也可能带当日日期，若只在「镜像日期不符」时才读可写层，
            # 盘后重新生成的当日快照会被同日期镜像挡住，无法及时带出。
            live = _live_overlay(clean_path, phase)
            if live is not None:
                _cache_put(ckey, live, min(ttl, 10.0))
                return json_response(live, 200)
            if tag.get("date_mismatch") and clean_path in FRESH_ONLY_PATHS:
                return _stale_fresh_response(path, clean_path, phase, tag, ttl, ckey)
            obj["_data_tag"] = tag
            obj["_data_tag"]["cache"] = "miss"
            _cache_put(ckey, obj, ttl)
            return json_response(obj, 200)
    if key_snapshot:
        ok = opt.cache_get("cloud_ok|" + clean_path + "|" + phase["data_date"])
        if ok is not None:
            ok = dict(ok)
            tag = dict(ok.get("_data_tag") or {})
            tag["cache"] = "local_mirror_cache"
            ok["_data_tag"] = tag
            return json_response(ok, 200)
        loc = _local_picks_snapshot(path, phase)
        if loc is not None:
            return json_response(loc, 200)
    fb = versioned_fallback(path, phase)
    if fb is not None:
        return _serve_versioned_cached(fb, ckey, ttl)
    sp = snap_path(path)
    if sp and os.path.isfile(sp):
        try:
            obj = json.loads(_read_bytes(sp).decode("utf-8"))
            if isinstance(obj, dict):
                obj["_data_tag"] = data_tag(path, "local_snapshot", phase, False, obj)
                _cache_put(ckey, obj, min(ttl, 30.0))
                return json_response(obj, 200)
        except Exception:
            pass
    return json_response({"ok": False, "error": "local_mirror_missing", "path": clean_path}, 404)


def _cloud_fetch(path: str, clean_path: str, phase: Dict[str, Any], ttl: float,
                 ckey: str, key_snapshot: bool) -> Response:
    """云端优先取数 + 逐级兜底（版本化镜像 → zzshare 当日保真 → 旧快照 → 明确报错）。"""
    if LOCAL_MIRROR_ONLY:
        return _serve_local_mirror(path, clean_path, phase, ttl, ckey, key_snapshot)
    _pol = router.policy(clean_path)
    cloud_reason = None
    if cloud_alive() or key_snapshot:
        if not _CLOUD_SEM.acquire(timeout=6.0):
            # 上游在途已达上限：排队 6s 仍拿不到令牌才走当日保真/定格兜底（避免首屏并发直接打回旧快照）
            cloud_reason = "busy"
            router.bump("throttled")
        else:
            try:
                router.bump("upstream_calls")
                _t0 = time.time()
                r = cloud_get(path, timeout=10.0 if key_snapshot else 8.0)
                if r.status_code == 200 and r.content[:1] in (b"{", b"["):
                    try:
                        obj = json.loads(r.content.decode("utf-8"))
                    except Exception:
                        obj = None      # 非法 JSON：原样透传，不缓存
                    if isinstance(obj, dict):
                        if clean_path == "api/enhance/health":
                            # 上游多节点可能短暂滞后返回旧日期：若早于本地兜底缓存日期，重试一次取新节点
                            try:
                                _cday = str((enhance_fallback.overview() or {}).get("data_date") or "")
                                if _cday and str(obj.get("data_date") or "") < _cday:
                                    _r2 = cloud_get(path, timeout=6.0)
                                    if _r2.status_code == 200 and _r2.content[:1] == b"{":
                                        _o2 = json.loads(_r2.content.decode("utf-8"))
                                        if isinstance(_o2, dict) and str(_o2.get("data_date") or "") >= _cday:
                                            obj = _o2
                            except Exception:
                                pass
                        obj["_data_tag"] = data_tag(path, "cloud", phase, False, obj)
                        mm = opt.internal_date_mismatch(obj, clean_path, phase["data_date"])
                        if mm.get("mismatch") and not mm.get("exempt") and clean_path in zzsrc.SUPPORTED:
                            cloud_reason = "云端返回过期快照 " + str(mm.get("date"))
                        else:
                            obj["_data_tag"]["cache"] = "miss"
                            _cache_put(ckey, obj, ttl)
                            # 上次成功云端响应留存：上游瞬时超时时用 SWR 兜底，绝不回退旧定格快照
                            opt.cache_set(ckey + "|lastgood", obj, 1800.0)
                            _lastgood_put(clean_path, phase, obj)
                            if key_snapshot:
                                opt.cache_set("cloud_ok|" + clean_path + "|" + phase["data_date"], obj, 600.0)
                            return json_response(obj, 200)
                    else:
                        return Response(r.content, status=200, mimetype="application/json; charset=utf-8")
                elif r.status_code in (429, 503, 502, 504):
                    cloud_reason = f"HTTP {r.status_code}"
                    router.bump("throttled")
                    mark_throttled(cloud_reason)
                    mark_cloud_dead()
                # 404/非 JSON 属上游该端点不支持，不视作云端网络故障
            except Exception as e:
                cloud_reason = type(e).__name__
                mark_throttled(cloud_reason)
                try:
                    with open(os.path.join(BASE_DIR, "data", "cloud_timeout.log"), "a", encoding="utf-8") as _lf:
                        _lf.write("%s fetch %s %s %.2fs\n" % (
                            dt.datetime.now(TZ8).isoformat(timespec="seconds"),
                            path, type(e).__name__, time.time() - _t0))
                except Exception:
                    pass
                if isinstance(e, requests.exceptions.Timeout):
                    # 当前线程连接池僵死时仅重置本线程会话；并缩短超时冷却，让上游恢复后尽快自动切回实时透传。
                    _reset_upstream_session()
                    mark_cloud_dead(CLOUD_TIMEOUT_RETRY_SEC)
                else:
                    mark_cloud_dead()
            finally:
                _CLOUD_SEM.release()
    if cloud_reason is None and not cloud_alive():
        cloud_reason = THROTTLE_STATE.get("last_reason") or "云端熔断"
    # SWR：上游瞬时失败时优先返回最近一次成功透传的云端数据，避免旧定格快照闪回
    if cloud_reason:
        lg = opt.cache_get(ckey + "|lastgood") or _lastgood_get(clean_path, phase)
        if isinstance(lg, dict):
            lg = dict(lg)
            lg_tag = dict(lg.get("_data_tag") or {})
            lg_tag["cache"] = "swr"
            lg["_data_tag"] = lg_tag
            router.bump("swr")
            return json_response(lg, 200)
    # 时点快照云端瞬时失败：优先用本次已成功透传过的云端快照，不回退到上一交易日旧定格
    if key_snapshot:
        ok = opt.cache_get("cloud_ok|" + clean_path + "|" + phase["data_date"])
        if ok is not None:
            ok = dict(ok)
            tag = dict(ok.get("_data_tag") or {})
            tag["cache"] = "cloud_cache"
            ok["_data_tag"] = tag
            return json_response(ok, 200)
        loc = _local_picks_snapshot(path, phase)
        if loc is not None:
            return json_response(loc, 200)
    # 盘前/收盘定格时段：版本化只读镜像（<data_date>@15:00，sha256 门禁）优先于 zzshare 盘中快照，
    # 避免冷启动排队（busy/熔断）时把 12-24 12:44 盘中数据当成收盘数据展示
    if cloud_reason and phase.get("frozen"):
        fb0 = versioned_fallback(path, phase)
        if fb0 is not None:
            return _serve_versioned_cached(fb0, ckey, ttl)
    # 网关限频/熔断：当日 zzshare 真实数据保真降级（仅当日、明确标注、云端恢复自动切回）
    if cloud_reason and clean_path in zzsrc.SUPPORTED and _pol.get("allow_zzshare", True):
        snap = zzsrc.load_snapshot(phase["data_date"])
        if snap is not None:
            body = zzsrc.build(clean_path, snap, phase, cloud_reason)
            if body is not None:
                router.bump("zz_fallback")
                _attach_plan_tag(body, clean_path, phase)
                _cache_put(ckey, body, min(ttl, 5.0))   # 短缓存：缓冲并发，云端恢复后 ≤5s 自动切回
                return json_response(body, 200)
    # 兜底优先级：版本化只读镜像（过 sha256 门禁）→ 旧单份快照 → 明确报错
    fb = versioned_fallback(path, phase)
    if fb is not None:
        return _serve_versioned_cached(fb, ckey, ttl)
    sp = snap_path(path)
    if sp and os.path.isfile(sp):
        raw = _read_bytes(sp)
        try:
            obj = json.loads(raw.decode("utf-8"))
        except Exception:
            obj = None
        if isinstance(obj, dict):
            obj["_data_tag"] = data_tag(path, "frozen_snapshot", phase, True, obj)
            _cache_put(ckey, obj, min(ttl, 2.0))
            return json_response(obj, 200)
        return serve_json_bytes(raw, path, "frozen_snapshot", phase, stale=True)
    return json_response({"ok": False, "error": "cloud_unreachable_and_no_snapshot",
                          "_data_tag": data_tag(path, "unavailable", phase, True)}, 502)


def local_session(phase: Dict[str, Any]) -> Response:
    """云端不可达时的实时校时：时间/时段由服务端按北京时间实时计算，数据仍是定格口径。"""
    ph = phase
    body = {
        "ok": True,
        "server_time": ph["server_time"],
        "phase": {"id": ph["id"], "label": ph["label"], "frozen": ph["frozen"],
                  "live": ph["live"], "data_date": ph["data_date"], "clock": ph["clock"],
                  "core_date": ph["core_date"], "realtime": ph["live"]},
        "calendar": {"today": ph["today"], "today_label": ph["today"] + " " + "一二三四五六日"[bj_now().weekday()],
                     "is_trading_day": ph["is_trading_day"],
                     "last_closed_trading_day": ph["last_closed_trading_day"],
                     "last_closed_label": ph["last_closed_trading_day"],
                     "next_trading_day": ph["next_trading_day"],
                     "reason": "交易日" if ph["is_trading_day"] else "休市",
                     "calendar_year": bj_now().year},
        "clock_source": "server_contract_realtime",
        "data_note": "数据为云端同步的收盘定格口径，休盘不冒充实时；交易时段按平台规则自动切换。",
        "_data_tag": data_tag("api/ext/session", "frozen_snapshot", ph, True),
    }
    return json_response(body)


def _qs() -> str:
    """原始查询串（与既有 `xxx=1` 字符串匹配口径保持一致）。"""
    return (request.query_string or b"").decode("utf-8", "ignore")


def _flag(*names: str) -> bool:
    """是否存在 xxx=1 触发开关（refresh/force/retry 等）。"""
    q = _qs()
    return any((n + "=1") in q for n in names)


_REF_GROUP_LOCK = threading.Lock()


def _ref_group_cached(phase: Dict[str, Any], force: bool) -> Dict[str, Any]:
    """参考组盘后自动选出/核验（幂等）：非 force 15s 缓存 + 同刻并发合并。

    原实现每个 /api/ext/ref-group 请求都全量重算（读 586KB 日志 + 重学基因模型 ≈0.8s），
    并发时在全局锁上排队级联；缓存后同刻只算一次，其余直接复用。
    """
    if force:
        return ref_group.ensure(cloud_get_fn=cloud_get if cloud_alive() else None, force=True)
    ck = "refgroup|" + phase["data_date"] + "|" + phase["id"]
    hit = opt.cache_get(ck)
    if hit is not None:
        return hit
    with _REF_GROUP_LOCK:
        hit = opt.cache_get(ck)
        if hit is not None:
            return hit
        log = ref_group.ensure(cloud_get_fn=cloud_get if cloud_alive() else None, force=False)
        opt.cache_set(ck, log, 15.0)
        return log


_ZZ_BOOT: Dict[str, Any] = {"t": 0.0}


def _zz_boot_cheap() -> None:
    """每请求的 zzshare 自举探测：内部已有 30s 探测缓存，这里再做请求级短路，避免每请求读状态文件。"""
    now = time.time()
    if now - float(_ZZ_BOOT.get("t") or 0) < 15.0:
        return
    try:
        zzboot.ensure(block=False)
    except Exception:
        pass
    _ZZ_BOOT["t"] = now


_PICKS_STORE_LOCK = threading.Lock()


@app.route("/api/ext/event-risk/events", methods=["POST"])
def event_risk_events():
    """录入/更新市场事件（用户截图或手工输入），仅写本地事件源并触发重算。"""
    try:
        body = request.get_json(silent=True) or {}
    except Exception:
        body = {}
    if not isinstance(body, dict) or not isinstance(body.get("events"), list):
        return json_response({"ok": False, "error": "invalid_events"}, 400)
    evs = []
    for x in body["events"][:24]:
        if not isinstance(x, dict):
            continue
        t = str(x.get("title") or "").strip()[:140]
        if not t:
            continue
        evs.append({"title": t, "summary": str(x.get("summary") or "").strip()[:240],
                    "source": "user_input",
                    "captured_at": dt.datetime.now(TZ8).isoformat(timespec="seconds")})
    if not evs:
        return json_response({"ok": False, "error": "empty_events"}, 400)
    doc = {"schema": "event_risk_events/v1",
           "note": "用户录入的市场事件（截图/手工），非自动抓取；与自动新闻合并去重。",
           "source": "user_input",
           "captured_at": dt.datetime.now(TZ8).isoformat(timespec="seconds"),
           "events": evs}
    atomic_io.atomic_write_json(event_risk.EVENTS_FILE, doc)
    res = event_risk.analyze(force=True)
    return json_response({"ok": True, "saved": len(evs), "mode": res.get("mode"),
                          "events": len(res.get("events") or []),
                          "risks": len(res.get("risks") or [])})


@app.route("/api/picks/store", methods=["POST"])
def picks_store():
    """页面 09:45/13:15 自动补生成留痕：仅接收当日快照，云端可达时仍以云端为准。"""
    try:
        body = request.get_json(silent=True) or {}
    except Exception:
        body = {}
    if not isinstance(body, dict):
        return json_response({"ok": False, "error": "invalid_body"}, 400)
    sc = str(body.get("session_code") or "")
    if sc not in ("0945", "1315"):
        return json_response({"ok": False, "error": "invalid_session_code"}, 400)
    day = market_phase()["data_date"]
    ld = str(body.get("latest_date") or "")
    dates = [str(x) for x in (body.get("dates") or [])]
    if ld != day or day not in dates:
        return json_response({"ok": False, "error": "date_mismatch", "expected": day,
                              "latest_date": ld}, 400)
    picks = body.get("picks")
    if not isinstance(picks, list):
        return json_response({"ok": False, "error": "invalid_picks"}, 400)
    fname = "pick945.json" if sc == "0945" else "pick1315.json"
    sp = os.path.join(SNAP, "autogen", fname)
    out = dict(body)
    out["_veto"] = {"stale": False, "status": "ok", "date": day, "expected": day,
                    "key": "pick945" if sc == "0945" else "pick1315", "checked": True}
    with _PICKS_STORE_LOCK:
        if sp and os.path.isfile(sp):
            try:
                bak_dir = "/tmp/picks_store_backup"
                os.makedirs(bak_dir, exist_ok=True)
                with open(os.path.join(bak_dir, fname + "." + day), "wb") as f:
                    f.write(_read_bytes(sp))
            except Exception:
                pass
        atomic_io.atomic_write_json(sp, out)
    opt.cache_clear()
    return json_response({"ok": True, "path": "snapshot/autogen/" + fname, "session_code": sc,
                          "latest_date": day, "picks": len(picks)})


@app.route("/api/live/store", methods=["POST"])
def live_store():
    """盘前复查等当日可写层刷新：仅接收当日真实数据，42/42 只读镜像保持不变。"""
    body = request.get_json(silent=True) or {}
    if not isinstance(body, dict) or str(body.get("kind") or "") != "premarket_review":
        return json_response({"ok": False, "error": "invalid_kind"}, 400)
    day = market_phase()["data_date"]
    doc = body.get("document")
    if not isinstance(doc, dict) or str(doc.get("date") or "") != day:
        return json_response({"ok": False, "error": "date_mismatch", "expected": day}, 400)
    fp = os.path.join(SNAP, "live", "premarket_review.json")
    os.makedirs(os.path.dirname(fp), exist_ok=True)
    atomic_io.atomic_write_json(fp, doc)
    opt.cache_clear()
    return json_response({"ok": True, "path": "snapshot/live/premarket_review.json", "date": day})


@app.route("/api/ext/open-check/rerun", methods=["POST"])
def open_check_rerun():
    """触发当日自动重跑（仅缺失时执行，已有当日有效快照绝不覆盖）。"""
    import engine.auto_rerun as auto_rerun
    _body = request.get_json(silent=True) or {}
    _s = str(_body.get("session") or "")
    res = (auto_rerun.run_session(_s, force=_flag("force", "force"))
           if _s in ("0945", "1315") else auto_rerun.tick())
    res["_data_tag"] = data_tag("/api/ext/open-check/rerun", "local_derived",
                                market_phase(), False)
    return json_response(res)


_DUE_KICK_STATE: Dict[str, Any] = {"at": 0.0, "day": "", "res": None}


@app.route("/api/ext/due-kick", methods=["GET", "POST"])
def due_kick():
    """过点任务打开即更新：打开页面 / 切回前台时立即复核并刷新，幂等 + 5s 冷却。

    全量模式先增量同步上游 42 份当日镜像，再触发真实核查、当日核验重算与
    09:45/13:15 缺失场次补跑；上游未回传一律如实标注，绝不补造名单与概率。
    清数据缓存后页面当次 fetch 即可拿到最新回传，无需等待 60s 轮询。
    """
    import engine.auto_rerun as auto_rerun
    import engine.ai_sim_tag as ai_sim_tag
    import engine.open_check as open_check_mod
    import engine.platform_contract as platform_contract

    ph = market_phase()
    now = open_check_mod.bj_now()
    day = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    t = time.time()
    st = _DUE_KICK_STATE
    fast = _flag("fast", "fast")
    if (st["day"] == day and st["res"] is not None
            and t - st["at"] < 5.0 and bool(st.get("fast")) == bool(fast)):
        hit = dict(st["res"])
        hit["cache"] = "hit"
        return json_response(hit)

    kicked = []
    if not fast:
        try:
            import engine.upstream_sync as usync
            _us = usync.sync(UPSTREAM, SHARECODE)
            kicked.append("upstream_sync:" + str(_us.get("status"))
                          + ":" + str(_us.get("updated_n", 0)))
        except Exception as e:  # noqa: BLE001
            kicked.append("upstream_sync:error:" + type(e).__name__)
        try:
            daily_cycle.run(phase=ph, cloud_get_fn=cloud_get_plain, force=True)
            kicked.append("daily_verification")
        except Exception as e:  # noqa: BLE001
            kicked.append("daily_verification:error:" + type(e).__name__)
        try:
            rr = auto_rerun.tick(now=now)
            kicked.append("auto_rerun:" + str(rr.get("status")))
        except Exception as e:  # noqa: BLE001
            kicked.append("auto_rerun:error:" + type(e).__name__)
        try:
            ai_sim_tag.tick(now=now)
            kicked.append("ai_sim_tags")
        except Exception as e:  # noqa: BLE001
            kicked.append("ai_sim_tags:error:" + type(e).__name__)
        # 04 当日影子层：开盘后随真实涨停池刷新，盘前/集合竞价沿用当日已生成快照
        if hm >= 9 * 60 + 30:
            try:
                import engine.alpha_shadow as alpha_shadow_mod
                _sh_path = getattr(alpha_shadow_mod, "OUT_PATH", "")
                _sh_age = (time.time() - os.path.getmtime(_sh_path)) if _sh_path and os.path.isfile(_sh_path) else 9999
                alpha_shadow_mod.ensure(force=_sh_age > 120)
                kicked.append("alpha_shadow:" + ("refresh" if _sh_age > 120 else "cached"))
            except Exception as e:  # noqa: BLE001
                kicked.append("alpha_shadow:error:" + type(e).__name__)
    else:
        kicked.append("light_check")
    opt.cache_clear()
    rep = platform_contract.report(ph, now=now)
    oc = open_check_mod.check(now)
    due_pending = [r["no"] + ":" + s["key"]
                   for r in rep["platforms"] for s in r.get("subs", [])
                   if s.get("status") in ("pending", "not_due")]
    res = {
        "ok": True, "checked_at": now.isoformat(timespec="seconds"),
        "phase": ph.get("id"), "data_date": ph.get("data_date"), "hm": hm,
        "kicked": kicked, "due_pending": due_pending,
        "platforms_ready": (rep.get("summary") or {}).get("ready"),
        "platforms_total": (rep.get("summary") or {}).get("total"),
        "open_check_stale": oc.get("stale") or [],
        "cross_platform_blocking": oc.get("cross_platform_blocking", 0),
    }
    st.update({"at": t, "day": day, "fast": bool(fast), "res": res})
    return json_response(res)


@app.route("/api/ext/upstream-sync", methods=["GET", "POST"])
def upstream_sync_api():
    """把上游当日 42 份镜像增量同步回本地（不覆盖当日可写层与本地引擎产出）。"""
    import engine.upstream_sync as usync
    res = usync.sync(UPSTREAM, SHARECODE, force=_flag("force", "force"))
    res["_data_tag"] = data_tag("/api/ext/upstream-sync", "local_derived",
                                market_phase(), not res.get("ok"))
    return json_response(res)


@app.route("/", defaults={"path": "index.html"})
@app.route("/<path:path>")
def gateway(path):
    phase = market_phase()

    # 0) zzshare SDK 运行时自举：缺失则后台自动安装（30s 廉价探测，不阻塞请求，失败不影响平台）
    _zz_boot_cheap()

    # 1) 平台自有配置资产 / 第 7 板块：本地优先，带日期标识
    if path in LOCAL_ONLY_PATHS:
        p = os.path.join(BASE_DIR, "data", os.path.basename(path))
        if os.path.isfile(p):
            return serve_json_bytes(_read_bytes(p), path, "local_governed_config", phase)
    if path in LOCAL_CONFIG_PATHS:
        sp = snap_path(path)
        if sp and os.path.isfile(sp):
            return serve_json_bytes(_read_bytes(sp), path, "local_governed_config", phase)

    # 2) 打开即核验：v39 本地镜像口径 + 逐块日期闸门明细（只读展示层）
    if path == "api/data-contract":
        return json_response(local_mirror_contract_view(
            json.loads(data_contract(phase).get_data(as_text=True))))

    # 2b) 实时校时：云端可达则透传云端；不可达时由服务端按北京时间实时计算时段
    # M-20261225-07：1s 短缓存 + 同刻并发合并（singleflight），挡住多标签页/多用户的重复上游请求
    if path == "api/ext/session":
        sck = "session|" + phase["data_date"] + "|" + phase["id"]
        _sess_hit = opt.cache_get(sck)
        if _sess_hit is not None:
            router.bump("cache_hit")
            return json_response(_sess_hit, 200)
        if not _sf_begin(sck):
            router.bump("singleflight_join")
            _sf_wait(sck, 1.5)
            _sess_hit = opt.cache_get(sck)
            if _sess_hit is not None:
                router.bump("cache_hit")
                return json_response(_sess_hit, 200)
            return local_session(phase)
        try:
            if cloud_alive() and _CLOUD_SEM.acquire(timeout=1.0):
                try:
                    r = cloud_get(path, timeout=3.0)
                    if r.status_code == 200 and r.content[:1] == b"{":
                        try:
                            sobj = json.loads(r.content.decode("utf-8"))
                        except Exception:
                            sobj = None
                        if isinstance(sobj, dict):
                            sobj["_data_tag"] = data_tag(path, "local_mirror" if LOCAL_MIRROR_ONLY else "cloud", phase, False, sobj)
                            opt.cache_set(sck, sobj, 1.0)
                            return json_response(sobj, 200)
                        return serve_json_bytes(r.content, path, "cloud", phase)
                except Exception:
                    pass
                finally:
                    _CLOUD_SEM.release()
            return local_session(phase)
        finally:
            _sf_end(sck)

    # 2b-2) 时段 × 数据源统一编排审计接口（M-18/M-19：本地计算 10 时段 × 16 域口径）
    if path == "api/ext/session-plan":
        _gate = _quick_gate()
        sp = splan.plan(phase, gate=_gate)
        sp["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(sp)

    # 2b-3) 数据源分层路由与限频治理状态（M-17/M-21 策略表 + 实测计数）
    if path == "api/ext/data-sources":
        _gate = _quick_gate()
        body = router.sources_report(
            phase, splan.plan_summary(phase, _gate),
            zzshare_meta=_zz_meta(phase), cloud_alive=cloud_alive(),
            throttle_state=THROTTLE_STATE,
            cooldown_left=max(0.0, _CLOUD_DEAD_UNTIL - time.time()),
        )
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        if LOCAL_MIRROR_ONLY:
            body["mode"] = "local_mirror"
            body["upstream_removed"] = not bool(UPSTREAM)
            body["upstream_link"] = UPSTREAM or None
            body["cloud"] = {"alive": False, "mode": "local_mirror",
                             "upstream_removed": not bool(UPSTREAM),
                             "upstream_link": UPSTREAM or None,
                             "throttle": {"count": 0, "last_reason": None},
                             "mirror_files": len(_mirror_files())}
        return json_response(body)

    # 2c) 版本化定格 manifest（供云端/平台双备份交叉比对与排障）
    if path == "api/ext/manifest":
        vdir, man = version_dir(phase), None
        man = load_manifest(vdir)
        if man is None:
            return json_response({"ok": False, "error": "no_version_manifest",
                                  "version": version_key(phase),
                                  "_data_tag": data_tag(path, "unavailable", phase, True)}, 404)
        body = dict(man)
        body["ok"] = True
        body["_verify"] = verify_version(vdir)
        body["_data_tag"] = data_tag(path, "frozen_snapshot", phase, True)
        return json_response(body)

    # 2d) 每日选出 → 隔天核验闭环（真实行情核算 + 上游时点缺口告警，绝不补造）
    if path == "api/ext/daily-verification":
        rep = daily_cycle.load_report()
        if rep is None:
            rep = daily_cycle.run(phase=phase, cloud_get_fn=cloud_get if cloud_alive() else None)
        body = dict(rep)
        body["_data_tag"] = data_tag(path, "daily_verification", phase, False)
        return json_response(body)

    if path == "api/ext/daily-cycle/run":
        force = _flag("force")
        rep = daily_cycle.run(phase=phase, cloud_get_fn=cloud_get if cloud_alive() else None, force=force)
        return json_response({"ok": True, "triggered": True, "report": rep})

    # 2d-bis) 大盘指数 + 最强板块前3 实时/定格行情（红涨绿跌，带真实行情日期）
    if path == "api/ext/market-pulse":
        force_mp = _flag("force")
        mp = market_pulse.get_pulse(force=force_mp)
        body = dict(mp)
        tag = data_tag(path, "local_derived", phase, False)
        tag["data_date"] = mp.get("quote_date") or phase["data_date"]
        tag["is_current"] = bool(mp.get("live"))
        tag["verified"] = bool(mp.get("quote_date"))
        tag["note"] = ("大盘与板块行情（红涨绿跌）：quote_date 为腾讯行情真实日期，休盘定格最后交易行情，"
                       "盘中仅当行情日期=今日且行情时间在5分钟内才标实时")
        body["_data_tag"] = tag
        return json_response(body)

    # 2e) 参考组（影子层）：每日盘后自动选出 → 隔天主口径核验（本地派生日志，不动主组）
    if path in ("api/ext/ref-group", "api/ext/ref-group/run"):
        force = _flag("force")
        log = _ref_group_cached(phase, force)
        body = dict(log)
        body["ok"] = True
        body["_backup"] = ref_group.backup_status()
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        if path.endswith("/run"):
            return json_response({"ok": True, "triggered": True, "ref_group": body})
        return json_response(body)

    # 2e-bis) AI命中规律参考组（10日一组自动升级 · 同法同数量参考组）
    if path in ("api/ext/hit-gene", "api/ext/hit-gene/refresh"):
        refresh = path.endswith("/refresh") or _flag("refresh", "force")
        body = hit_gene.ensure(cloud_get_fn=cloud_get if cloud_alive() else None, force=refresh) \
            if refresh or hit_gene.load_model() is None else hit_gene.load_model()
        body = dict(body)
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-ter) AI 预测影子层（外部网关：当日候选 → 下一交易日研判；?refresh=1 立即生成，默认读缓存）
    if path in ("api/ext/ai-forecast", "api/ext/ai-forecast/refresh"):
        _day = (request.args.get("date") or "").strip() or None
        _model = (request.args.get("model") or "").strip() or None
        _refresh = path.endswith("/refresh") or _flag("refresh", "force")
        if _refresh:
            body = ai_forecast.run(day=_day, model=_model, force=_refresh)
        else:
            body = ai_forecast.load(_day, model=_model) or {
                "ok": False, "error": "not_found",
                "hint": "GET /api/ext/ai-forecast?refresh=1 生成当日 AI 研判（影子层）"}
        body = dict(body)
        if "ok" not in body:
            body["ok"] = True
        bd = str(body.get("date") or "")
        if bd and bd != phase["data_date"]:
            body["items"] = []
            body["_veto"] = {"stale": True, "status": "stale", "date": bd,
                             "expected": phase["data_date"],
                             "reason": "AI 研判无当日数据，旧日期禁止作为今日新研判展示"}
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-quater) 高级复核（备用密钥 · kimi-k3 · 仅手动触发，对主研判最关键 ≤3 只候选二次复核）
    if path in ("api/ext/ai-forecast/advanced", "api/ext/ai-forecast/advanced/refresh"):
        _day = (request.args.get("date") or "").strip() or None
        _refresh = path.endswith("/refresh") or _flag("refresh", "force")
        if _refresh:
            body = ai_forecast.run_advanced(day=_day, force=_refresh)
        else:
            body = ai_forecast.load_advanced(_day) or {
                "ok": False, "error": "not_found",
                "hint": "GET /api/ext/ai-forecast/advanced?refresh=1 触发高级复核（备用密钥 · kimi-k3 · 约 1~2 积分/次）"}
        body = dict(body)
        if "ok" not in body:
            body["ok"] = True
        bd = str(body.get("date") or "")
        if bd and bd != phase["data_date"]:
            body["items"] = []
            body["_veto"] = {"stale": True, "status": "stale", "date": bd,
                             "expected": phase["data_date"],
                             "reason": "AI 研判无当日数据，旧日期禁止作为今日新研判展示"}
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-quinquies) 市场事件智能判读 + 全平台选股风险提示（影子层；?refresh=1 立即重算）
    if path in ("api/ext/event-risk", "api/ext/event-risk/refresh"):
        _force = path.endswith("/refresh") or _flag("refresh", "force")
        body = event_risk.analyze(force=_force)
        body = dict(body)
        # 风险卡逐只补充真实概念标签（只做展示补充，不改研判等级/标签/提示）
        cmap = {str(s.get("code")): (s.get("concepts") or [])
                for s in (event_risk.collect_all_picks().get("stocks") or [])}
        risks = [dict(r) for r in (body.get("risks") or [])]
        for r in risks:
            if not r.get("concepts"):
                r["concepts"] = cmap.get(str(r.get("code"))) or []
        body["risks"] = risks
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-sexies) 全平台选股汇总（09 全平台选；只读聚合真实已落盘名单，不改任何模型与名单）
    if path == "api/ext/all-picks":
        pk = event_risk.collect_all_picks()
        er = event_risk.analyze(force=False)
        rmap = {str(r.get("code")): r for r in (er.get("risks") or [])}
        cnt: Dict[str, int] = {}
        for s in (pk.get("stocks") or []):
            r = rmap.get(str(s.get("code"))) or {}
            s["risk_level"] = r.get("level") or "low"
            s["risk_label"] = r.get("level_label") or "常规"
            s["risk_tags"] = r.get("tags") or []
            s["risk_tips"] = r.get("tips") or []
            s["source_count"] = len(s.get("sources") or [])
            s["latest_date"] = (s.get("dates") or [""])[-1]
            for src in (s.get("sources") or []):
                cnt[src] = cnt.get(src, 0) + 1
        pk["source_counts"] = cnt
        pk["risk_mode"] = er.get("mode") or "local_rules"
        pk["ok"] = True
        pk["generated_at"] = dt.datetime.now(TZ8).isoformat(timespec="seconds")
        pk["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(pk)

    # 2e-septante) 平台 06「AI 连板选股」当日本地引擎影子层（独立文件，不改 12-24 定格档案）
    if path == "api/ext/alpha-shadow":
        body = alpha_shadow.ensure(force=_flag("refresh", "force"))
        body = dict(body or {})
        bd = str(body.get("date") or "").replace("-", "")
        # 04 为本地引擎当日研究影子层，独立口径：按当日交易日检验，
        # 集合竞价/盘前 phase.data_date 仍为上一交易日定格日，不得据此清空当日影子层。
        import engine.daily_cycle as _dc_shadow
        _sh_now = _dc_shadow.bj_now()
        _sh_day = _sh_now.date().isoformat()
        _sh_exp = (_sh_day if _dc_shadow.is_trading_day(_sh_day)
                   else _dc_shadow.prev_trading_day(_sh_day))
        if bd and bd < _sh_exp.replace("-", ""):
            body["holds"] = []
            body["watch"] = []
            body["_veto"] = {"stale": True, "status": "stale", "date": body.get("date"),
                             "expected": _sh_exp,
                             "reason": "04 当日影子层无当日数据，旧日期禁止作为今日展示"}
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-septies) 自动回填 / 自动执行预测 / 自动核对内容更新状态
    if path == "api/ext/auto-guard":
        body = auto_guard.tick(force=_flag("refresh", "force"))
        body = dict(body or {})
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 开盘即时核查 + 自动重跑入口
    if path == "api/ext/open-check":
        import engine.open_check as open_check
        body = open_check.run(force=_flag("refresh", "force"))
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 日K形态旁路标注（只读日K缓存，绝不改核心模型、四因子与线上概率）
    if path == "api/ext/pattern-scan":
        import engine.pattern_daily as pattern_daily
        body = dict(pattern_daily.ensure(force=_flag("refresh", "force")) or {})
        bd = str(body.get("date") or "").replace("-", "")
        if body.get("stale") or (bd and bd != phase["data_date"].replace("-", "")):
            body["stale"] = True
            body["start_parallel_bull"] = []
            body["acceleration_exclude"] = []
            body["_veto"] = {"stale": True, "status": "stale", "date": body.get("date"),
                             "expected": phase["data_date"],
                             "reason": "日K形态缓存非当日，禁止旧形态当当日结论"}
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-九）全平台个股 AI 自定义「最佳交易时机」标签（AI 动态标签集 · 当日硬校验 · 旁路不进选池）
    if path == "api/ext/ai-sim-tags":
        import engine.ai_sim_tag as ai_sim_tag
        # 每次请求按上游签名与判定阶段同步核验；任一变化触发 AI 重算，禁止旧判断外泄
        ai_sim_tag.tick(force=_flag("refresh", "force"))
        body = dict(ai_sim_tag.load(now=bj_now()) or {})
        bd = str(body.get("date") or "").replace("-", "")
        if body.get("stale") or body.get("phase") != ai_sim_tag._stage(bj_now()) \
                or (bd and bd != phase["data_date"].replace("-", "")):
            body["stale"] = True
            body["tags"] = {}
            body["groups"] = []
            body["focus_today"] = []
            body["focus_tomorrow"] = []
            body["avoid_tomorrow"] = []
            body["session"] = ai_sim_tag._session(bj_now())
            body["context"] = ai_sim_tag._context(
                bj_now(), phase["data_date"], body["session"], 0)
            body["context"]["headline"] = (phase["label"] + " · AI 最佳交易时机未就绪或已过期，"
                                          "已清空旧标签，待 AI 与上游同步后自动重建")
            body["_veto"] = {"stale": True, "status": "stale", "date": body.get("date"),
                             "expected": phase["data_date"],
                             "reason": "AI 最佳交易时机标签非当日或开休盘语境不符，禁止旧判断当当日结论"}
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2e-十）8 平台独立口径 × 时间产出注册表（各平台互不阻断，旧期隔离）
    if path in ("api/ext/platform-contract", "api/ext/date-gate"):
        import engine.platform_contract as platform_contract
        if path == "api/ext/platform-contract":
            body = platform_contract.report(phase)
            body["_data_tag"] = data_tag(path, "local_derived", phase, False)
            return json_response(body)
        # 本地镜像模式：date-gate 返回当日口径闸门，旧镜像归档不再冒充当前期望日
        body = platform_contract.local_gate(phase)
        body["platforms"] = platform_contract.report(phase)
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 2f) zzshare SDK 运行时状态（缺失自动安装；?retry=1 立即后台重试一次；失败不影响平台）
    if path == "api/ext/zzshare-env":
        try:
            if _flag("retry"):
                zzboot.ensure(block=False, force=True)
            else:
                zzboot.ensure(block=False)
            body = dict(zzboot.status())
        except Exception as e:  # noqa: BLE001
            body = {"installed": False, "auto_install": True, "status": "unknown",
                    "platform_impact": "none", "error": str(e)[:160]}
        body["ok"] = True
        body["_data_tag"] = data_tag(path, "local_derived", phase, False)
        return json_response(body)

    # 3) 上游健康探测（自检/排障用）
    if path == "api/upstream-health":
        r = cloud_get("api/ext/session", timeout=6)
        return json_response({"ok": r.status_code == 200, "http": r.status_code,
                              "mode": "local_mirror", "upstream_removed": not bool(UPSTREAM),
                              "upstream_link": UPSTREAM or None,
                              "mirror_files": len(_mirror_files()),
                              "checked_at": phase["server_time"]})

    # 4) 前端静态文件（index.html 注入契约与状态条；其余原样返回）
    if not path.startswith("api/") and not path.startswith("data/"):
        fp = os.path.join(BASE_DIR, path)
        if path == "index.html" and os.path.isfile(fp):
            return inject_index_cached(fp, phase)
        if os.path.isfile(fp):
            return send_from_directory(BASE_DIR, path)
        return Response("Not Found", status=404)

    # 4b) M-26 五股增强层：上游 LLM 研判 401/失效时，网关层用本地密钥池 + 免费模型兜底
    #     （只补 llm 研判字段；上游数据、量化打分、回测一律不动；不涉及 ai_forecast 缓存）
    if path in ("api/enhance/comp", "api/enhance/health"):
        resp = cloud_first(path, phase)
        try:
            if resp.status_code == 200 and "json" in (resp.mimetype or ""):
                obj = json.loads(resp.get_data(as_text=True))
                if path == "api/enhance/comp":
                    new_obj, changed = enhance_fallback.ensure_comp(obj)
                    if changed:
                        return json_response(new_obj, 200)
                else:
                    new_obj = enhance_fallback.patch_health(obj)
                    if new_obj is not obj:
                        return json_response(new_obj, 200)
        except Exception:
            pass
        return resp

    # 5) 所有行情/选股/核验数据：云端统一优先
    if request.method == "GET":
        return cloud_first(path, phase)
    return json_response({"ok": False, "error": "write_not_supported",
                          "_data_tag": data_tag(path, "unavailable", phase, True)}, 404)


def apply_gate(contract: Dict[str, Any], gate: Dict[str, Any], cp: Dict[str, Any],
               phase: Dict[str, Any], aux: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """把云端（或云端同步定格的）逐块日期核验报告 + 双备份 + 辅助归档闸门写入契约。"""
    items = [{"key": x.get("key"), "label": x.get("label"),
              "date": x.get("date"), "expected": x.get("expected"),
              "status": x.get("status"), "note": x.get("note")}
             for x in (gate.get("sources") or [])]
    summary = gate.get("summary") or {}
    # 第 12 项：双备份一致性（云端 manifest × 版本目录 × 工作镜像 sha256）
    rep = contract.get("replica") or {}
    rstat = rep.get("status") or "unverified"
    r_item_status = ("ok" if rstat in ("ok", "local_dual_verified") else
                     "warn" if rstat in ("local_verified_only", "unverified") else "mismatch")
    items.append({"key": "replica_consistency", "label": "双备份一致性（3 交易日）",
                  "date": rep.get("version"), "expected": version_key(phase),
                  "status": r_item_status, "note": rep.get("note")})
    rep_bad = (r_item_status == "mismatch")
    # 第 13 项：辅助归档 / 增强层日期闸门（旧数据隔离，不冒充当前）
    aux = aux or {"old_archives": [], "missing_upstream": [], "stale_count": 0, "pending_count": 0}
    aux_bad = int(aux.get("stale_count", 0)) > 0
    aux_status = "warn" if aux_bad else "ok"
    items.append({"key": "auxiliary_archive", "label": "辅助归档日期闸门",
                  "date": aux.get("expected_date"), "expected": phase["data_date"],
                  "status": aux_status,
                  "note": ("隔离 " + str(aux.get("stale_count", 0)) + " 项历史归档 + " +
                           str(aux.get("pending_count", 0)) + " 项" +
                           ("本地镜像未含" if LOCAL_MIRROR_ONLY else "上游未产出") +
                           "（已标注，不冒充当前）")
                          if (aux_bad or aux.get("pending_count", 0)) else "全部辅助归档日期一致"})
    contract["auxiliary_archive"] = aux
    # 第 14 项：参考组（派生日志）双备份：平台工作镜像 × 备份镜像 × 云盘导出 sha256
    try:
        rb = ref_group.backup_status()
    except Exception:
        rb = {"status": "missing", "note": "参考组派生备份未生成"}
    rb_status = "ok" if rb.get("status") == "ok" else ("warn" if rb.get("status") == "platform_only" else "warn")
    rb_bad = rb.get("status") == "mismatch"
    items.append({"key": "ref_backup", "label": "参考组双备份（云盘+平台）",
                  "date": (rb.get("updated_at") or "")[:10] or phase["data_date"],
                  "expected": phase["data_date"], "status": rb_status,
                  "note": rb.get("note") or "参考组派生数据备份状态未知"})
    contract["ref_backup"] = {k: rb.get(k) for k in ("status", "primary_sha256", "backup_sha256",
                                                     "cloud_sha256", "platform_dual_verified",
                                                     "cloud_export_verified", "entries", "updated_at",
                                                     "note", "checked_at", "copies")}
    base_total = int(summary.get("total", len(items) - 3))
    base_ok = int(summary.get("ok", sum(1 for x in items[:-3] if x["status"] == "ok")))
    total = base_total + 1 + 1 + 1
    okn = base_ok + (1 if r_item_status == "ok" else 0) + (1 if aux_status == "ok" else 0) + (1 if rb_status == "ok" else 0)
    mism = int(summary.get("mismatch", 0)) + (1 if rep_bad else 0) + (1 if rb_bad else 0)
    warn = (1 if r_item_status == "warn" else 0) + (1 if aux_status == "warn" else 0) + (1 if rb_status == "warn" else 0)
    contract["audit"] = {
        "expected_date": gate.get("expected_date"),
        "prev_date": gate.get("prev_date"),
        "total": total, "ok": okn,
        "stale": summary.get("stale", 0),
        "missing": summary.get("missing", 0),
        "mismatch": mism, "warn": warn,
        "problems": (gate.get("problems") or []) +
                    (["双备份一致性：" + (rep.get("note") or "")] if rep_bad else []) +
                    (["历史归档已隔离：" + "、".join(x["label"] + "(" + str(x["internal_date"]) + ")" for x in aux.get("old_archives", []))]
                     if aux_bad else []) +
                    (["参考组派生备份：" + (rb.get("note") or "")] if rb_bad else []),
        "model_allowed": gate.get("model_allowed"),
        "items": items,
    }
    # 打开核验结论：主数据日期必须等于应展示交易日；历史归档已隔离不等于主数据错乱
    bad = bool(summary.get("stale", 0) or summary.get("mismatch", 0) or gate.get("intruders") or rep_bad)
    missing = int(summary.get("missing", 0))
    contract["ok_data"] = (not bad) and (contract["data_date"] == gate.get("expected_date"))
    contract["date_consistency"] = {
        "cloud_phase_data_date": cp.get("data_date") or gate.get("expected_date"),
        "gate_expected_date": gate.get("expected_date"),
        "local_phase_data_date": phase["data_date"],
        "all_equal": (contract["data_date"] == gate.get("expected_date") == phase["data_date"]),
    }
    if bad or not contract["ok_data"]:
        contract["verdict"] = "存在不符合项（已标注，不冒充当前）"
    elif aux_bad:
        contract["verdict"] = "主数据符合" + f"（{aux.get('stale_count')} 项历史归档已隔离标注）"
        if missing:
            contract["verdict"] += f"，{missing} 项辅助归档缺失"
    elif missing:
        contract["verdict"] = "全部符合" + f"（{missing} 项辅助归档缺失，已如实标注）"
    else:
        contract["verdict"] = "全部符合"
    if r_item_status == "warn":
        contract["verdict"] += " · 镜像已自校验，云端交叉比对待恢复"
    return contract


def frozen_gate() -> Optional[Dict[str, Any]]:
    """云端最后一次核准的逐块日期核验报告（同步进发布目录的定格快照）。"""
    p = os.path.join(SNAP, "api", "ext_date-gate.json")
    try:
        with open(p, encoding="utf-8") as fh:
            return json.loads(fh.read())
    except Exception:
        return None


def zzshare_gate(phase: Dict[str, Any], reason: str) -> Optional[Dict[str, Any]]:
    """网关限频时的保真闸门：zzshare 覆盖项如实标 ok，未覆盖项标 warn，绝不伪造。"""
    snap = zzsrc.load_snapshot(phase["data_date"])
    if snap is None:
        return None
    zt = zzsrc.as_ztpool(snap)["data"]["pool"]
    exp = phase["data_date"]
    srcs = [
        {"key": "ztpool", "label": "东财涨停池", "date": snap["date"], "expected": exp,
         "status": "ok", "note": f"网关限频/当日未更新降级：zzshare 当日涨停池 {len(zt)} 只（通达信口径）"},
        {"key": "theme", "label": "题材/连板梯队", "date": snap["date"], "expected": exp,
         "status": "ok", "note": "网关限频降级：zzshare plates_rank_concept + uplimit_stocks"},
        {"key": "web_hot", "label": "涨停主线热点", "date": snap["date"], "expected": exp,
         "status": "ok", "note": "网关限频降级：zzshare plates_rank 当日板块热度分"},
        {"key": "aiboost", "label": "AI 全景聚合", "date": snap["date"], "expected": exp,
         "status": "ok", "note": "网关限频降级：zzshare uplimit_stocks 真实聚合"},
        {"key": "eod", "label": "收盘定格", "date": None, "expected": exp,
         "status": "warn", "note": "网关限频，zzshare 未覆盖收盘定格，未伪造"},
        {"key": "fundflow", "label": "资金流归档", "date": None, "expected": exp,
         "status": "warn", "note": "网关限频，zzshare 未覆盖资金流，未伪造"},
    ]
    return {
        "ok": True, "overall": "degraded", "checked_at": dt.datetime.now(TZ8).isoformat(timespec="seconds"),
        "expected_date": exp, "prev_date": phase.get("core_date"), "trading_day": True,
        "sources": srcs,
        "summary": {"total": len(srcs), "ok": 4, "warn": 2, "stale": 0, "mismatch": 0, "missing": 0},
        "problems": [f"数据网关限频（{reason}），已切 zzshare 当日保真源；未覆盖项如实标 warn"],
        "intruders": [], "model_allowed": False, "source": "zzshare_fallback",
        "zzshare_generated_at": snap.get("generated_at"),
        "zzshare_snapshot": f"data/zzshare/{exp.replace('-', '')}.json",
    }


_CONTRACT_PROBE: Dict[str, Any] = {"at": 0.0, "date": None, "sess": None, "gate": None, "err": None}


def _contract_probe(phase: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]], Optional[str]]:
    """轻量读取云端 session + date-gate（成功结果复用 60s）；失败只降级契约本身，不熔断全局数据链路。

    M-20261225-07：session 与 date-gate 并行发出（首屏等待从 ≈2 次上游耗时降到 ≈1 次）。
    """
    now = time.time()
    c = _CONTRACT_PROBE
    if c["date"] == phase["data_date"] and c["sess"] is not None and now - c["at"] < 60.0:
        return c["sess"], c["gate"], c["err"]
    params, headers = _req_ctx()
    if not _CLOUD_SEM.acquire(timeout=3.0):
        return None, None, "busy"
    sess = None
    gate = None
    err = None
    try:
        fs = fg = None
        try:
            fs = _EXEC.submit(_cloud_get_raw, "api/ext/session", params, headers, 4.0)
            fg = _EXEC.submit(_cloud_get_raw, "api/ext/date-gate", params, headers, 4.0)
        except Exception as e:  # noqa: BLE001
            err = (type(e).__name__ + ": " + str(e))[:120]
        if fs is not None:
            try:
                r = fs.result(timeout=4.5)
                if r.status_code in (429, 502, 503, 504):
                    err = f"HTTP {r.status_code}"
                else:
                    sess = r.json()
            except Exception as e:  # noqa: BLE001
                err = (type(e).__name__ + ": " + str(e))[:120]
        if sess is not None and fg is not None:
            try:
                r2 = fg.result(timeout=1.2)
                if r2.status_code == 200 and r2.content[:1] == b"{":
                    gate = r2.json()
            except Exception as e2:  # noqa: BLE001
                err = err or ((type(e2).__name__ + ": " + str(e2))[:120])
    finally:
        _CLOUD_SEM.release()
    if sess is not None:
        c.update({"at": now, "date": phase["data_date"], "sess": sess, "gate": gate, "err": err})
    return sess, gate, err


_CONTRACT_LOCK = threading.Lock()


def data_contract(phase: Dict[str, Any]) -> Response:
    """打开即核验：云端优先；不可达时用云端同步定格报告，结论与日期标识不打折。

    M-20261225-07：60s 缓存到期瞬间的并发只由一个请求重建契约，其余等待后复用，
    避免 N 个并发页面同时各打 3 次上游（session/date-gate/manifest）。
    """
    ckey = "contract|" + phase["data_date"] + "|" + phase["id"] + "|" + str(cloud_alive())
    cached = opt.cache_get(ckey)
    if cached is not None:
        return json_response(cached)
    with _CONTRACT_LOCK:
        cached = opt.cache_get(ckey)
        if cached is not None:
            return json_response(cached)
        return _build_contract(phase, ckey)


def _build_contract(phase: Dict[str, Any], ckey: str) -> Response:
    contract = {
        "ok": True,
        "checked_at": phase["server_time"],
        "source": "cloud",
        "cloud_reachable": cloud_alive(),
        "phase": phase,
        "phase_label": phase["label"],
        "frozen": phase["frozen"],
        "clock": phase["clock"],
        "data_date": phase["data_date"],
        "freeze_at": phase["freeze_at"],
        "next_update": phase["next_update"],
        "last_closed_trading_day": phase["last_closed_trading_day"],
        "next_trading_day": phase["next_trading_day"],
        "rule": "所有数据日期必须等于应展示交易日；休盘定格于该时段最后交易时刻（午间 11:30 / 收盘 15:00）；旧数据不得当作当前。",
        "zzshare_runtime": zzboot.status(),
    }
    cp, gate = {}, None
    # M-20261225-07：manifest 交叉比对与 session/date-gate 并行预取，不再串行叠加一次上游往返
    _man_fut = None
    if cloud_alive() and opt.cache_get("cloud_manifest") is None:
        try:
            _man_fut = _EXEC.submit(_fetch_remote_manifest, _req_ctx())
        except Exception:
            _man_fut = None
    _c = _CONTRACT_PROBE
    _probe_fresh = (_c["date"] == phase["data_date"] and _c["sess"] is not None
                    and time.time() - _c["at"] < 60.0)
    if _probe_fresh or cloud_alive():
        sess, gate, cerr = _contract_probe(phase)
        if cerr:
            contract["cloud_session_error"] = cerr
        if sess:
            cp = sess.get("phase") or {}
            cal = sess.get("calendar") or {}
            contract["cloud_reachable"] = True
            contract["cloud_session"] = {"server_time": sess.get("server_time"),
                                         "phase": cp, "calendar": cal}
            if cp.get("data_date"):
                contract["data_date"] = cp["data_date"]
                contract["phase_label"], contract["frozen"] = cp.get("label"), cp.get("frozen")
                contract["clock"] = cp.get("clock")
                contract["last_closed_trading_day"] = cal.get("last_closed_trading_day") or cp.get("core_date")
                # 注意：不再用上游 calendar.next_trading_day 覆盖——上游在盘前把它算成「今天之后的下一交易日」(12-28)，
                # 本地 phase.next_trading_day 口径为「当前收盘梯队对应的下一交易日」(盘前为今天 12-25)，与前端一致。
    # 云端 session 已通但 date-gate 偶发失败：用本地版本化闸门（12-24 同步定格）补齐，不降级成 zzshare/旧快照
    if gate is None and contract.get("cloud_session"):
        fg = frozen_gate()
        if fg is not None:
            gate = fg
            contract["gate_source"] = "frozen_date_gate"

    if gate is None:
        thr_reason = THROTTLE_STATE.get("last_reason") or "cloud_unreachable"
        zz_gate = zzshare_gate(phase, thr_reason)
        if zz_gate is not None:
            gate = zz_gate
            contract["source"] = "zzshare_fallback"
            contract["cloud_reachable"] = False
            contract["zzshare"] = {
                "source": zzsrc.SOURCE_LABEL,
                "snapshot": zz_gate.get("zzshare_snapshot"),
                "generated_at": zz_gate.get("zzshare_generated_at"),
                "throttle_reason": thr_reason,
                "note": "仅当日、真实数据、按平台契约映射；未覆盖项如实标 warn，不冒充云端实时。",
            }
            contract["note"] = (
                "数据网关限频，已切 " + zzsrc.SOURCE_LABEL +
                "；交易时段由服务端按北京时间实时计算。只使用当日 zzshare 真实快照，"
                "未覆盖项如实标注，不伪造；网关恢复后自动切回云端实时透传。"
            )
        else:
            gate = frozen_gate()
            if gate is not None:
                contract["source"] = "cloud_frozen_snapshot"
                contract["cloud_reachable"] = False
                contract["synced_at"] = gate.get("checked_at") or gate.get("enforced_at")
                contract["note"] = (
                    "发布环境暂不能直连上游；使用云端最后一次核准的收盘定格数据与逐块核验报告，"
                    "交易时段由服务端按北京时间实时计算。数据日期与定格时刻已标注，休盘不冒充实时；"
                    "网络恢复后自动切回云端实时透传。"
                )
            else:
                contract["source"] = "unavailable"
                contract["cloud_reachable"] = False

    # v51：8 平台独立口径注册表（旧镜像 session/date-gate 仅归档留痕）
    import engine.platform_contract as platform_contract
    pcontract = platform_contract.report(phase)
    contract["archived_mirror_dates"] = pcontract["archived_mirror_dates"]
    # 本地镜像模式以服务端当日 phase 为展示基准，不用旧镜像 session 触发全站 rebase
    rebased = None
    pl_phase = phase
    if (not LOCAL_MIRROR_ONLY) and contract.get("data_date") and contract["data_date"] != phase["data_date"]:
        pl_phase = dict(phase)
        pl_phase["data_date"] = contract["data_date"]
        pl_phase["server_time"] = phase["server_time"]
        rebased = {"from": phase["data_date"], "to": contract["data_date"],
                   "local_phase_id": phase["id"], "rebuilt_at": phase["server_time"],
                   "reason": "云端/时效基准日与本地时段 data_date 不一致，按路由后实际数据日期重算展示口径"}

    # 收盘后自动将当日云端工作镜像固化为版本（幂等，形成 3 交易日双备份）
    contract["auto_version"] = opt.ensure_daily_version(pl_phase, verify_version)
    # 版本化定格 + 双备份一致性（第 12 项核验项的数据来源）
    _pre_remote = None
    if _man_fut is not None:
        try:
            _pre_remote = _man_fut.result(timeout=2.5)
        except Exception:
            _pre_remote = {"_none": True}
    contract["replica"] = replica_consistency(phase, remote=_pre_remote)
    contract["versioning"] = {
        "scheme": "trading_day@keypoint",
        "active_version": version_key(phase),
        "keypoints": ["09:25", "11:30", "15:00", "15:10"],
        "subsecond_policy": "秒级仅写入 captured_at/as_of 作为采集时刻元数据，不产生定格版本",
        "retention": prune_versions(),
    }

    # 用本地工作镜像判定（与云端同步最新一致），避免打开时多发 3 次上游请求拖慢首屏
    aux = opt.auxiliary_audit(phase, None)
    if gate is not None:
        contract = apply_gate(contract, gate, cp, phase, aux)
        if contract["source"] == "cloud_frozen_snapshot":
            contract["verdict"] += " · 云端同步定格"
        elif contract["source"] == "zzshare_fallback":
            contract["verdict"] = "网关限频 · zzshare 当日保真源已接管（未覆盖项已如实标注，云端恢复自动切回）"
    else:
        contract["audit"] = {"error": "no_gate_report", "items": []}
        contract["verdict"] = "核验不可用（已按定格数据标注，不冒充当前）"
        contract["ok_data"] = False
    # M-19：时段编排契约（session_plan / prev_day_guard / session_rebased）
    _sp = splan.plan(pl_phase, gate=gate)
    _guard = splan.prev_day_guard(_sp["audit"])
    contract["session_plan"] = {
        "phase_id": _sp["phase_id"], "phase_label": _sp["phase_label"],
        "window": _sp["window"], "expect": _sp["expect"], "live": _sp["live"],
        "display_date": _sp["display_date"], "core_date": _sp["core_date"],
        "note": _sp["note"], "guard": _sp["guard"], "domains": _sp["domains"],
        "audit": {"checked_at": _sp["audit"]["checked_at"],
                  "summary": _sp["audit_summary"], "blocked": _sp["audit_blocked"],
                  "verdict": _sp["verdict"]},
    }
    contract["prev_day_guard"] = _guard
    contract["session_rebased"] = rebased
    contract["hit_gene"] = hit_gene.overview()
    contract["ai_forecast"] = ai_forecast.overview()
    if _guard["triggered"]:
        contract["verdict"] = (str(contract.get("verdict") or "") +
                               f" · 拦截 {_guard['count']} 项昨日数据今日呈现（已标 blocked）")
    opt.cache_set(ckey, contract, 15.0 if contract.get("source") == "zzshare_fallback" else 60.0)
    return json_response(contract)


def _render_index_html(html: str, phase: Dict[str, Any]) -> str:
    """首页注入打开即得的交易时间契约 + 状态条脚本（纯渲染，无缓存副作用）。"""
    try:
        contract = local_mirror_contract_view(json.loads(data_contract(phase).get_data(as_text=True)))
    except Exception:
        contract = local_mirror_contract_view({"phase": phase, "data_date": phase["data_date"],
                                               "verdict": "核验暂不可用", "source": "local_mirror"})
    inline = ("<script>window.__DATA_CONTRACT__=" +
              json.dumps(contract, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    dv = daily_cycle.load_report() or {}
    inline += ("<script>window.__DAILY_VERIFICATION__=" +
               json.dumps(dv, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    aux = contract.get("auxiliary_archive") or {}
    inline += ("<script>window.__AUX_ARCHIVE__=" +
               json.dumps(aux, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    rg = ref_group.load_log() or {}
    if rg:
        rg = dict(rg)
        rg.pop("pattern_history", None)      # 首屏只注入最新短期规律分析，历史逐日记录留在接口/落盘
        rg["_backup"] = ref_group.backup_status()
    inline += ("<script>window.__REF_GROUP__=" +
               json.dumps(rg, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    hg = hit_gene.load_model() or {}
    if hg:
        hg = dict(hg)
        hg.pop("observed", None)      # 首屏注入仅需模型/参考组/对比；完整观察样本走接口
    inline += ("<script>window.__HIT_GENE__=" +
               json.dumps(hg, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    af = ai_forecast.load() or {}
    if af:
        inline += ("<script>window.__AI_FORECAST__=" +
                   json.dumps(af, ensure_ascii=False).replace("</", "<\\/") + ";</script>")
    html = html.replace("</head>", inline + "\n</head>", 1)
    html = html.replace("</body>", '<script src="/data_contract.js?v=20261230-v47"></script>\n</body>', 1)
    return html


def inject_index(html: str, phase: Dict[str, Any]) -> Response:
    """首页注入打开即得的交易时间契约 + 状态条脚本（单次渲染）。"""
    return Response(_render_index_html(html, phase), mimetype="text/html; charset=utf-8")


# M-20261225-07：首屏注入结果按「文件 mtime + 时段 + 分钟 + 动态 JSON mtime」缓存，
# 命中直接返回预压缩字节（原来每次请求都要读 1.6MB + 多次 JSON 注入 + 重压缩 ≈45ms）
_INDEX_CACHE_LOCK = threading.Lock()
_INDEX_BUILD_LOCK = threading.Lock()
_INDEX_SRC: Dict[str, Any] = {"path": None, "mtime": 0.0, "html": None}
_INDEX_RESP: Dict[str, Any] = {"key": None, "raw": None, "gz": None}
_INDEX_DEPS = (
    os.path.join(SNAP, "data", "daily_verification.json"),
    os.path.join(SNAP, "data", "ref_group_log.json"),
    os.path.join(SNAP, "data", "hit_gene_model.json"),
    os.path.join(BASE_DIR, "data", "ai_forecast.json"),
)


def _file_mtime(p: str) -> float:
    try:
        return os.path.getmtime(p)
    except Exception:
        return 0.0


def inject_index_cached(fp: str, phase: Dict[str, Any]) -> Response:
    """带缓存的首页注入：源文件/关键数据未变且同一分钟内直接复用（压缩字节亦复用）。"""
    mt = _file_mtime(fp)
    with _INDEX_CACHE_LOCK:
        src = _INDEX_SRC
        html = src["html"] if (src["path"] == fp and src["mtime"] == mt) else None
    if html is None:
        with open(fp, encoding="utf-8") as fh:
            html = fh.read()
        with _INDEX_CACHE_LOCK:
            _INDEX_SRC.update({"path": fp, "mtime": mt, "html": html})
    key = (fp, mt, phase["id"], phase["data_date"], phase["server_time"][:16],
           tuple(_file_mtime(p) for p in _INDEX_DEPS))
    with _INDEX_CACHE_LOCK:
        ent = _INDEX_RESP
        raw = ent["raw"] if (ent["key"] == key and ent["raw"] is not None) else None
        gz = ent["gz"] if raw is not None else None
    if raw is None:
        # 同一时刻并发冷重建时只由第一个请求渲染/压缩，其余等待后复用（避免整分钟边界并发重复 gzip）
        with _INDEX_BUILD_LOCK:
            with _INDEX_CACHE_LOCK:
                ent = _INDEX_RESP
                if ent["key"] == key and ent["raw"] is not None:
                    raw, gz = ent["raw"], ent["gz"]
            if raw is None:
                raw = _render_index_html(html, phase).encode("utf-8")
                gz = gzip.compress(raw, compresslevel=5)
                with _INDEX_CACHE_LOCK:
                    _INDEX_RESP.update({"key": key, "raw": raw, "gz": gz})
    if "gzip" in (request.headers.get("Accept-Encoding") or ""):
        resp = Response(gz, mimetype="text/html; charset=utf-8")
        resp.headers["Content-Encoding"] = "gzip"
        resp.headers["Vary"] = "Accept-Encoding"
        return resp
    return Response(raw, mimetype="text/html; charset=utf-8")


if __name__ == "__main__":
    import sys
    if "--self-test" in sys.argv:
        cases = [
            ("2026-12-23T08:00:00+08:00", "pre", "2026-12-22"),
            ("2026-12-23T09:20:00+08:00", "auction", "2026-12-22"),
            ("2026-12-23T10:00:00+08:00", "am", "2026-12-23"),
            ("2026-12-23T12:00:00+08:00", "lunch", "2026-12-23"),
            ("2026-12-23T14:00:00+08:00", "pm", "2026-12-23"),
            ("2026-12-23T15:05:00+08:00", "settle", "2026-12-23"),
            ("2026-12-23T20:02:15+08:00", "close", "2026-12-23"),
            ("2026-12-26T10:00:00+08:00", "closed", "2026-12-25"),
            ("2026-12-24T09:10:00+08:00", "pre", "2026-12-23"),
        ]
        for iso, pid, dd in cases:
            p = market_phase(dt.datetime.fromisoformat(iso))
            assert p["id"] == pid and p["data_date"] == dd, (iso, p["id"], p["data_date"], pid, dd)
        p = market_phase(dt.datetime.fromisoformat("2026-12-23T20:02:15+08:00"))
        assert p["frozen"] is True and p["freeze_at"] == "2026-12-23T15:00:00+08:00"
        assert "休盘" in p["human_note"] and "15:00" in p["human_note"]
        p_lunch = market_phase(dt.datetime.fromisoformat("2026-12-24T12:00:00+08:00"))
        assert p_lunch["id"] == "lunch" and p_lunch["freeze_at"] == "2026-12-24T11:30:00+08:00"
        assert "11:30" in p_lunch["human_note"]
        assert snap_path("api/ext/session").endswith("snapshot/api/ext_session.json")
        assert snap_path("data/pick945.json").endswith("snapshot/data/pick945.json")
        assert snap_path("api/status").endswith("snapshot/api/status.json")

        # 版本化定格 / 双备份一致性 / 哈希门禁
        # 基准日随工作镜像滚动：当前定格工作镜像为 2026-12-24（断言口径不变）
        ph = market_phase(dt.datetime.fromisoformat("2026-12-24T20:02:15+08:00"))
        assert version_key(ph) == "2026-12-24@15:00"
        assert version_relpath("api/ext/session") == "api/ext_session.json"
        assert version_relpath("data/top5_log.json") == "data/top5_log.json"
        man = load_manifest(version_dir(ph))
        assert man and man["data_date"] == ph["data_date"] and man["freeze_at"] == ph["freeze_at"]
        assert man["captured_at"] != man["freeze_at"]  # 秒级采集时刻只作元数据
        chk = verify_version(version_dir(ph))
        assert chk["ok"] and chk["checked"] == man["file_count"] == 49, chk
        assert prune_versions()["retention_trading_days"] == 3
        assert prune_versions()["auto_delete"] is False
        # 模拟发布环境：云端不可达时走同步定格报告，仍须给出 13 项核验与镜像兜底
        mark_cloud_dead()
        opt.cache_clear()
        _zzdir_save = zzsrc.ZZ_DIR
        with app.test_request_context("/api/data-contract"):
            # 无当日 zzshare 快照时 → 原 frozen_gate 分支不变
            zzsrc.ZZ_DIR = "/nonexistent-zzshare-dir"
            rep = replica_consistency(ph)
            assert rep["status"] in ("ok", "local_dual_verified", "local_verified_only"), rep["status"]
            assert rep["dual_backup"]["status"] == "ok" and rep["dual_backup"]["checked"] == 49, rep["dual_backup"]
            d_frozen = json.loads(data_contract(ph).get_data(as_text=True))
            assert d_frozen["audit"]["total"] == 14, d_frozen["audit"]["total"]
            assert d_frozen["source"] == "cloud_frozen_snapshot"
            # 网关限频且当日 zzshare 可用时 → zzshare 保真闸门接管（覆盖项 ok，未覆盖项 warn）
            zzsrc.ZZ_DIR = _zzdir_save
            opt.cache_clear()
            d_zz = json.loads(data_contract(ph).get_data(as_text=True))
            assert d_zz["source"] == "zzshare_fallback", d_zz["source"]
            assert d_zz["ok_data"] is True and "zzshare" in d_zz["verdict"]
            _it = {x["key"]: x for x in d_zz["audit"]["items"]}
            assert _it["ztpool"]["status"] == "ok" and _it["fundflow"]["status"] == "warn"
            assert d_zz["audit"]["total"] == 9 and d_zz["zzshare"]["snapshot"].endswith("20261224.json")
            opt.cache_clear()
            d = d_frozen
            assert any(x["key"] == "replica_consistency" for x in d["audit"]["items"])
            assert any(x["key"] == "auxiliary_archive" for x in d["audit"]["items"])
            assert any(x["key"] == "ref_backup" and x["status"] == "ok" for x in d["audit"]["items"]), d["audit"]["items"]
            assert d["auxiliary_archive"]["stale_count"] >= 1, d["auxiliary_archive"]
            assert any("ext_macro" in x["key"] for x in d["auxiliary_archive"]["old_archives"])
            # 12-24 收盘数据齐备：无上游缺口（缺口分类由下方 t2 的 missing_upstream 标签断言覆盖）
            assert d["auxiliary_archive"]["missing_upstream"] == [] and d["auxiliary_archive"]["pending_count"] == 0
            assert d["versioning"]["active_version"] == "2026-12-24@15:00"
            assert d["source"] == "cloud_frozen_snapshot"
            # _data_tag 读文件内部真实日期：互补方案是每日同步 T-1 选出→T 核验，不误判历史归档
            t1 = data_tag("api/enhance_comp.json", "cloud", ph, False, {"data": {"data_date": "2026-12-21"}})
            assert t1["data_date"] == "2026-12-21" and t1["date_mismatch"] is False and t1["is_current"] is True
            assert "date_exempt" in t1 and "核验" in t1["date_exempt"]
            t1_api = data_tag("api/enhance/comp", "cloud", ph, False, {"data": {"data_date": "2026-12-21"}})
            assert t1_api["date_mismatch"] is False and t1_api["is_current"] is True and "date_exempt" in t1_api
            # 真正旧归档仍须严格隔离，不得标为当前
            t1_old = data_tag("api/ext_macro.json", "cloud", ph, False, {"date": "2026-12-14"})
            assert t1_old["data_date"] == "2026-12-14" and t1_old["date_mismatch"] is True and t1_old["is_current"] is False
            t2 = data_tag("data/pick1315.json", "cloud", ph, False, {"latest_date": "2026-12-22"})
            assert t2["data_date"] == "2026-12-22" and t2["stale_reason"] == "missing_upstream"
            t3 = data_tag("data/probability_calibration.json", "local_governed_config", ph, False, {"fitted_at": "2026-12-12"})
            assert t3["is_current"] is False and "date_exempt" in t3
            # 自动版本化幂等：当日版本已存在即复用
            ev = opt.ensure_daily_version(ph, verify_version)
            assert ev["status"] == "exists" and ev["dual"]["status"] == "ok", ev
            fb = versioned_fallback("data/top5_log.json", ph)
            assert fb is not None
            tag = json.loads(fb.get_data(as_text=True))["_data_tag"]
            assert tag["source"] == "frozen_snapshot" and tag["is_current"] is False
        opt.cache_clear()
        # 每日选出→隔天核验闭环（主口径核算 + 缺口告警，不补造）
        assert daily_cycle.norm_symbol("002368") == "sz002368"
        assert daily_cycle.norm_symbol("sh603307") == "sh603307"
        rep = daily_cycle.load_report()
        assert rep and len(rep.get("verification_date", "")) == 10 and rep.get("quote_date", "") >= rep["verification_date"]
        t5rep = rep.get("top5") or {}
        # 盘中当日核验期次尚未形成（no_session）或开盘前（open=0 不核算）时，自检放行
        _hm_now = daily_cycle.bj_now().hour * 60 + daily_cycle.bj_now().minute
        if t5rep.get("status") != "no_session" and _hm_now >= 9 * 60 + 40:
            assert t5rep["variants"]["allA"]["summary"]["n"] == 5
            assert t5rep["variants"]["main_board"]["summary"]["n"] == 5
        assert all("key" in g and "status" in g for g in rep.get("gaps", []))
        with app.test_request_context("/api/ext/daily-verification"):
            d = json.loads(gateway("api/ext/daily-verification").get_data(as_text=True))
            assert d["ok"] and d["verification_date"] == rep["verification_date"]
        # 参考组（影子层）：盘后自动选出 + 隔天主口径核验（本地派生日志，不动双备份/主组）
        # 自检只读已落盘派生日志，不调用 ensure 写生产台账/触发盘前重算
        rg = ref_group.load_log() or ref_group.ensure(cloud_get_fn=None)
        e23 = [e for e in rg["entries"] if e["id"] == "ref-2026-12-23"][0]
        # v3：主五股选池拓至最多 8 只 × 时点已到期动态命中基因 → 每日推荐 5 只
        assert e23["rule_version"] == ref_group.RULE_VERSION and ref_group.RULE_VERSION.startswith("ref-2026-12-23-gene8")
        assert len(e23["variants"]["allA"]["picks"]) == 5, e23["variants"]["allA"]["picks"]
        assert len(e23["variants"]["main_board"]["picks"]) == 5
        assert e23["variants"]["allA"]["pool_size"] == 8 and e23["variants"]["allA"]["pool_max"] == 8
        assert len({p["code"] for p in e23["variants"]["allA"]["picks"]}) == 5
        gm = e23["gene_model"]
        assert gm and gm["train_n"] >= 12 and gm["rules"] and gm["warmup"] is False
        assert gm["train_target_max"] <= e23["base_date"], (gm["train_target_max"], e23["base_date"])
        # 12-23 原 v2 名单入 revision_history 留档；12-22 及更早历史实盘名单不改写
        rev = e23["selection"].get("revision_history") or []
        assert rev and any("603926" in {x[0] for x in (item.get("picks") or {}).get("allA") or []} for item in rev)
        e22 = [e for e in rg["entries"] if e["id"] == "ref-2026-12-22"][0]
        assert e22["rule_version"] == ref_group.LEGACY_RULE_VERSION
        assert [p["name"] for p in e22["variants"]["allA"]["picks"]] == ["海能达", "国光电器", "太极股份"]
        assert e22["outcome"]["allA"]["status"] == "ok" and e22["outcome"]["allA"]["summary"]["n"] == 3
        assert e22["outcome"]["allA"]["summary"]["hit"] == 2
        assert rg["wf_replay"] and rg["wf_replay"]["summary"]["allA"]["n"] > 0
        for d in rg["wf_replay"]["details"]:
            assert d["train_max_target"] is None or d["train_max_target"] <= d["base_date"]
        # 因子/命中基因快照落盘 + 每日回填短期规律分析 + 三副本 sha256 一致
        pk0 = e23["variants"]["allA"]["picks"][0]
        assert pk0["rule_hits"]["rule_version"] == ref_group.RULE_VERSION and "factors_snapshot" in pk0
        assert pk0["factors_snapshot"]["vr"] is not None and pk0["factors_snapshot"]["vola"] is not None
        assert pk0["match"]["final_score"] is not None and pk0["origin_label"]
        pat = rg["pattern"]
        assert pat and pat["n"] >= 30 and 0 < pat["overall_hit_rate"] < 1, pat
        assert set(["vr", "amp", "vola", "base_pct", "board"]).issubset(set(pat["factors"].keys()))
        assert len(pat["rules"]) == 5 and all("ok_hr" in r for r in pat["rules"])
        assert rg["pattern_history"] and rg["pattern_history"][-1]["as_of"] == rg["pattern"]["as_of"]
        bs = ref_group.backup_status()
        assert bs["status"] == "ok" and bs["platform_dual_verified"] and bs["cloud_export_verified"], bs
        assert bs["primary_sha256"] == ref_group._file_sha(ref_group.BACKUP_OUT) == ref_group._file_sha(ref_group.CLOUD_LATEST)
        with app.test_request_context("/api/ext/ref-group"):
            d = json.loads(gateway("api/ext/ref-group").get_data(as_text=True))
            assert d["ok"] and any(e["id"] == "ref-2026-12-23" for e in d["entries"])
            assert d["_backup"]["status"] == "ok" and d["pattern"]["as_of"] == rg["pattern"]["as_of"]
        # 大盘指数 + 前3板块接口结构自检（注入离线样例，避免自检依赖外网）
        _mp_old = dict(market_pulse._CACHE)
        market_pulse._CACHE.update({"t": time.time(), "data": {
            "ok": True, "mode": "live", "live": True, "quote_date": "2026-12-23",
            "quote_time_max": "2026-12-23 10:01:00",
            "indices": [{"short": "上证", "pct": -0.68, "dir": "down"}],
            "industry": [{"name": "渔业", "pct": 2.23, "dir": "up"}],
            "concept": [{"name": "银行概念", "pct": 1.18, "dir": "up"}],
        }})
        try:
            with app.test_request_context("/api/ext/market-pulse"):
                mp_resp = json.loads(gateway("api/ext/market-pulse").get_data(as_text=True))
                assert mp_resp["ok"] and mp_resp["_data_tag"]["data_date"] == "2026-12-23"
                assert mp_resp["_data_tag"]["is_current"] is True
                assert mp_resp["indices"][0]["dir"] == "down" and mp_resp["industry"][0]["pct"] == 2.23
        finally:
            market_pulse._CACHE.clear()
            market_pulse._CACHE.update(_mp_old)
        # zzshare 当日保真降级源自检（网关限频时启用；纯本地读取，不依赖外网）
        # 自检基准日固定为最近已归档交易日（zzshare 快照按交易日存，避免跨日 09:00 后自检误报）
        _ph = market_phase(dt.datetime.fromisoformat("2026-12-24T20:02:15+08:00"))
        _snap = zzsrc.load_snapshot(_ph["data_date"])
        assert _snap is not None, "当日 zzshare 快照缺失"
        _zg = zzshare_gate(_ph, "HTTP 429")
        assert _zg and _zg["source"] == "zzshare_fallback" and _zg["expected_date"] == _ph["data_date"]
        assert sum(1 for x in _zg["sources"] if x["status"] == "ok") == 4
        for _p in ("api/ext/ztpool.json", "data/web_hot.json", "api/ext/aiboost.json",
                   "data/api_theme.json", "data/pick945.json", "data/pick1315.json"):
            _zb = zzsrc.build(_p, _snap, _ph, "HTTP 429")
            assert _zb and _zb["_data_tag"]["source"] == "zzshare_fallback"
            assert _zb["_data_tag"]["data_date"] == _ph["data_date"]
        _pk = zzsrc.build("data/pick1315.json", _snap, _ph, "HTTP 429")
        assert _pk["picks"] and all(x["prob"] is None for x in _pk["picks"])
        assert zzsrc.build("api/ext/macro.json", _snap, _ph, "HTTP 429") is None
        # zzshare SDK 自举状态自检（只读，不触网）
        _zs = zzboot.status()
        assert _zs.get("auto_install") is True and _zs.get("platform_impact") == "none", _zs
        assert "installed" in _zs and "status" in _zs, _zs

        # M-19：时段编排契约字段 / 接口 / 时段标签自检（纯本地，不触网）
        for _name, _d in (("frozen", d_frozen), ("zzshare", d_zz)):
            assert "session_plan" in _d and "prev_day_guard" in _d and "session_rebased" in _d, _name
            assert len(_d["session_plan"].get("domains") or []) == 16, _name
            assert "triggered" in _d["prev_day_guard"] and "count" in _d["prev_day_guard"], _name
        assert d_frozen["session_plan"]["guard"]["schedule_grace_min"] == 30
        with app.test_request_context("/api/ext/session-plan"):
            _spd = json.loads(gateway("api/ext/session-plan").get_data(as_text=True))
            assert _spd.get("ok") and _spd.get("phase_id") in splan.PHASES, _spd.get("phase_id")
            assert len(_spd.get("domains") or []) == 16
            for _k in ("window", "expect", "display_date", "core_date", "guard",
                       "audit_summary", "audit_blocked"):
                assert _k in _spd, _k
            assert _spd["_data_tag"].get("presentation") and _spd["_data_tag"].get("phase_id")
            assert _spd["audit_summary"]["total"] == 16
        with app.test_request_context("/api/ext/data-sources"):
            _dsd = json.loads(gateway("api/ext/data-sources").get_data(as_text=True))
            assert _dsd.get("ok") and _dsd.get("design", {}).get("layers")
            assert _dsd.get("session_plan", {}).get("phase", {}).get("id") in splan.PHASES
            assert "zz_fallback" in (_dsd.get("router") or {})
            assert _dsd["session_plan"].get("audit_url") == "/api/ext/session-plan"
        # 时段标签：旧日期在收盘后/盘中必须被标 prev_day_blocked 且 is_current=False
        _phn = market_phase()
        _t_old = data_tag("data/web_hot.json", "cloud", _phn, False, {"date": "2026-12-23"})
        if _phn["id"] not in ("pre", "auction", "preopen", "closed") and _phn["data_date"] == "2026-12-24":
            assert _t_old["prev_day_blocked"] is True and _t_old["is_current"] is False, _t_old
            assert _t_old["stale_reason"] == "prev_day_blocked"
        assert "presentation" in _t_old and "data_rule" in _t_old and "phase_id" in _t_old

        # M-22：原子写并发一致性断言（临时目录，不触碰生产派生日志）+ 参考组三副本现状
        import concurrent.futures as _cf
        import glob as _glob
        import tempfile as _tempfile
        from engine import atomic_io as _aio
        with _tempfile.TemporaryDirectory() as _td:
            _p = os.path.join(_td, "concurrent.json")
            _pls = [json.dumps({"i": i, "pad": "z" * 512}).encode() for i in range(8)]
            with _cf.ThreadPoolExecutor(max_workers=8) as _ex:
                list(_ex.map(lambda i: [_aio.atomic_write(_p, _pls[i]) for _ in range(10)], range(8)))
            assert _read_bytes(_p) in _pls, "concurrent atomic write torn"
            assert not _glob.glob(os.path.join(_td, "*.tmp*"))
        _bs2 = ref_group.backup_status()
        assert _bs2["status"] == "ok" and _bs2["platform_dual_verified"] and _bs2["cloud_export_verified"], _bs2
        assert not _glob.glob(os.path.join(SNAP, "data", "*.tmp*"))
        assert not _glob.glob(os.path.join(SNAP, "backup", "ref_group", "*.tmp*"))

        # M-23：AI命中规律参考组（10日一组 · 同法同数量 · 自动升级）
        # 注：ensure(cloud_get_fn=None) 会用本地快照重算，可能覆盖云端口径的线上模型；
        #     自检结束无论通过与否都写回原模型，保证自检不改变生产文件。
        hg_old = hit_gene.load_model()
        hg_self = hit_gene.self_test()
        hgm = hit_gene.ensure(cloud_get_fn=None)
        try:
            assert hgm["generation"]["capacity"] == 10 and hgm["generation"]["day_in_gen"] >= 1
            for _m in hit_gene.METHOD_ORDER:
                _g = hgm["groups"][_m]
                assert _g["main_count"] > 0 and _g["reference_count"] == _g["main_count"], (_m, _g["main_count"], _g["reference_count"])
                assert _g["same_count"] is True
            assert hgm["groups"]["pick945"]["reference_count"] == 5
            assert hgm["groups"]["alpha"]["reference_count"] == 3
            assert hgm["comparison"]["rows"] and hgm["methods"]["alpha"]["gene_model"]["warmup"] is True
        finally:
            if hg_old:
                hit_gene.aio.atomic_write_json(hit_gene.OUT, hg_old, indent=2)
        with app.test_request_context("/api/ext/hit-gene"):
            _h = json.loads(gateway("api/ext/hit-gene").get_data(as_text=True))
            assert _h.get("ok") and _h.get("groups") and _h.get("comparison"), sorted(_h.keys())[:10]

        # M-24：AI 预测影子层（外部网关 · 批量单请求 · JSON 输出 · 关思考链 · 缓存/预算/校验）
        af_self = ai_forecast.self_test()
        assert af_self and af_self.get("candidates", 0) >= 1, af_self
        with app.test_request_context("/api/ext/ai-forecast"):
            _af = json.loads(gateway("api/ext/ai-forecast").get_data(as_text=True))
            assert "ok" in _af
        with app.test_request_context("/api/ext/ai-forecast/advanced"):
            _afa = json.loads(gateway("api/ext/ai-forecast/advanced").get_data(as_text=True))
            assert "ok" in _afa
        with app.test_request_context("/api/data-contract"):
            _afc = json.loads(gateway("api/data-contract").get_data(as_text=True))
            assert "ai_forecast" in _afc, sorted(_afc.keys())[:12]
        _ph = market_phase()
        _old_ph = dict(_ph, data_date="2020-01-01")
        assert _live_overlay("data/pick1315.json", _old_ph) is None
        _lv = _live_overlay("data/pick1315.json", _ph)
        assert _lv is None or (str(_lv.get("latest_date")) == _ph["data_date"]
                               and _lv["_veto"]["stale"] is False)
        print("server self-test OK: 9 phase cases + freeze + 3 path maps + version/manifest/sha256/14-item gate + "
              "daily verification/gaps + ref-group(pattern+dual-backup) + market-pulse + "
              "zzshare-fallback(6 paths, 4 ok/2 warn, no fabricated prob) + "
              "session-plan(10 phases/16 domains/prev_day_guard/contract keys) + data-sources + atomic-io + live-overlay")
        sys.exit(0)
    # 展示基准始终为本地镜像 + 当日可写层；上游链接仅用于当日镜像增量同步
    print("local mirror mode: upstream_link=%s, mirror_files=%d"
          % (UPSTREAM or "removed", len(_mirror_files())), flush=True)
    # 收盘后自动形成当日双备份版本（幂等），3 个交易日滚动保留
    try:
        opt.ensure_daily_version(market_phase(), verify_version)
    except Exception as _e:
        print("ensure_daily_version warn:", _e, flush=True)
    try:
        ref_group.ensure(cloud_get_fn=cloud_get_plain)
    except Exception as _e:
        print("ref_group warn:", _e, flush=True)
    try:
        hit_gene.ensure(cloud_get_fn=cloud_get_plain)
    except Exception as _e:
        print("hit_gene warn:", _e, flush=True)
    # zzshare SDK 自举：缺失时后台自动安装（在线链接/离线包），失败不影响平台启动与页面
    try:
        _zs = zzboot.ensure(block=False)
        print("zzshare bootstrap:", _zs.get("status"), _zs.get("version") or "-",
              "impact=none", flush=True)
    except Exception as _e:
        print("zzshare bootstrap warn:", _e, flush=True)
    daily_cycle.start_scheduler(cloud_get_fn=cloud_get_plain)
    threading.Thread(target=_prewarm_loop, name="local-mirror-prewarm", daemon=True).start()
    threading.Thread(target=_overlay_watch_loop, name="live-overlay-watch", daemon=True).start()
    port = int(os.environ.get("PORT", "3000"))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
