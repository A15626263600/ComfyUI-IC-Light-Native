# -*- coding: utf-8 -*-
"""
平台全链路准确性与双备份优化（2026-12-23）

职责：
  1) 内部真实日期提取：_data_tag 不再用当前时段推算日期冒充，改读文件内部真实日期；
     与应展示交易日不符时标 date_mismatch / is_current=false / stale_reason。
  2) 辅助归档闸门：把增强层（enhance_health / ext_macro）与
     pick1315 / premarket_review 等易漏端点纳入打开核验，旧归档明确隔离标注；
     enhance_comp 按「每日同步·T-1 选出→T 核验」豁免，不误判历史归档。
  3) 双副本哈希比对：版本化只读镜像 × 工作镜像（snapshot/data + snapshot/api）逐文件 sha256，
     与云端 manifest 交叉比对构成三层状态；不自动删除任何历史版本。
  4) 交易日自动版本化：收盘定格后若当日版本不存在，由云端同步工作镜像生成
     <data_date>@15:00 版本与 manifest，3 个交易日自然滚动保留。
"""
import hashlib
import json
import os
import re
import shutil
import threading
import time
from typing import Any, Dict, Optional, Tuple

from engine import atomic_io as aio

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP = os.path.join(BASE_DIR, "snapshot")
DATA_DIR = os.path.join(SNAP, "data")
API_DIR = os.path.join(SNAP, "api")
VERSIONS_DIR = os.path.join(SNAP, "versions")
DATE_RE = re.compile(r"^20\d\d-\d\d-\d\d$")
DATE_KEYS = ("data_date", "latest_date", "date", "verification_date", "expected_date")

# 配置资产 / 按设计就是上一交易日的数据：不按「当日行情日期」判错配
DATE_EXEMPT = {
    "data/model_config.json": "governed_config",
    "data/probability_calibration.json": "calibration_config",
    "data/prev_ladder.json": "prev_trading_day_ladder",
}
# 旧归档类：内部日期早于应展示交易日 = 历史归档混入当前页面，必须隔离标注
OLD_ARCHIVE_KEYS = {
    "api/enhance_health.json": "增强层健康检查",
    "api/ext_macro.json": "盘前官方新闻",
}
# 每日同步·T-1 收盘选出→T 日核验类：内部日期是「选出日」而非「当前行情日」，
# 与全A五股 Top5 同口径参与当前选股与隔天核验，不得按历史归档隔离
NEXT_DAY_VERIFY_KEYS = {
    "api/enhance_comp.json": "互补方案（每日同步·T-1 选出→T 核验）",
    "api/enhance/comp": "互补方案（每日同步·T-1 选出→T 核验）",
}
# 上游缺产出类：时点已过但当日未生成，不是「算错」，但也不能冒充当前
MISSING_UPSTREAM_KEYS = {
    "data/pick1315.json": "13:15 午后 AI 选股",
    "data/premarket_review.json": "盘前研判",
    "data/pick1315_validation.json": "13:15 快照校验",
    "data/pick945_validation.json": "09:45 快照校验",
}

_CACHE_LOCK = threading.RLock()
_CACHE: Dict[str, Tuple[float, Any]] = {}


def cache_get(key: str):
    with _CACHE_LOCK:
        hit = _CACHE.get(key)
        if hit and hit[0] > time.time():
            return hit[1]
        if hit:
            _CACHE.pop(key, None)
    return None


def cache_set(key: str, value: Any, ttl: float) -> None:
    with _CACHE_LOCK:
        # 防止缓存无限增长
        if len(_CACHE) > 400:
            now = time.time()
            for k in [k for k, v in _CACHE.items() if v[0] <= now]:
                _CACHE.pop(k, None)
        _CACHE[key] = (time.time() + ttl, value)


def cache_del(key: str) -> None:
    with _CACHE_LOCK:
        _CACHE.pop(key, None)


def cache_clear() -> None:
    with _CACHE_LOCK:
        _CACHE.clear()


def extract_internal_date(obj: Any, path: str) -> Tuple[Optional[str], Optional[str]]:
    """从 JSON 内部提取真实数据日期；返回 (日期, 字段名/豁免原因)。"""
    if not isinstance(obj, dict):
        return None, None
    if path in DATE_EXEMPT:
        return None, DATE_EXEMPT[path]
    for k in DATE_KEYS:
        v = obj.get(k)
        if isinstance(v, str) and DATE_RE.match(v):
            return v, k
    sub = obj.get("data")
    if isinstance(sub, dict):
        for k in ("data_date", "latest_date", "date"):
            v = sub.get(k)
            if isinstance(v, str) and DATE_RE.match(v):
                return v, "data." + k
    return None, None


def internal_date_mismatch(obj: Any, path: str, expected: str) -> Dict[str, Any]:
    """判断文件内部日期是否与应展示交易日冲突；配置/上一交易日梯队豁免。"""
    d, basis = extract_internal_date(obj, path)
    if basis == "governed_config":
        return {"exempt": True, "reason": "平台治理配置资产，非行情数据", "date": None}
    if basis == "calibration_config":
        return {"exempt": True, "reason": "滚动校准表按拟合日期归档，非行情数据", "date": None}
    if basis == "prev_trading_day_ladder":
        return {"exempt": True, "reason": "按设计记录上一交易日收盘梯队", "date": d}
    if path in NEXT_DAY_VERIFY_KEYS:
        return {"exempt": True, "reason": "每日同步更新：" + str(d) + " 收盘选出、目标 " + expected +
                " 核验（与五股 Top5 同口径，参与当前选股与隔天核验）", "date": d, "basis": basis}
    if d is None or d == expected:
        return {"exempt": False, "mismatch": False, "date": d, "basis": basis}
    kind = ("old_archive" if path in OLD_ARCHIVE_KEYS else
            "missing_upstream" if path in MISSING_UPSTREAM_KEYS else "date_mismatch")
    return {"exempt": False, "mismatch": True, "date": d, "basis": basis, "kind": kind}


def file_sha256(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def mirror_relpath(rel: str) -> Optional[str]:
    """版本目录相对路径 → 工作镜像（snapshot/api 或 snapshot/data）绝对路径。"""
    if rel.startswith("api/"):
        name = rel[len("api/"):].replace("/", "_")
        if not name.endswith(".json"):
            name += ".json"
        return os.path.join(API_DIR, name)
    if rel.startswith("data/"):
        return os.path.join(DATA_DIR, rel[len("data/"):])
    return None


def dual_snapshot_check(vdir: str, man: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """版本目录 × 工作镜像逐文件 sha256 比对（同一份云端定格数据的双副本）。"""
    if not man or not os.path.isdir(vdir):
        return {"status": "unverified", "checked": 0, "total": 0, "mismatches": [], "missing": [],
                "note": "当日定格版本尚未生成，双副本待定格后核验"}
    files = man.get("files") or {}
    mismatches, missing, checked = [], [], 0
    for rel, meta in sorted(files.items()):
        mp = mirror_relpath(rel)
        if not mp or not os.path.isfile(mp):
            missing.append(rel)
            continue
        checked += 1
        if file_sha256(mp) != meta.get("sha256"):
            mismatches.append(rel)
    status = "mismatch" if mismatches else ("ok" if checked == len(files) else "partial")
    return {"status": status, "checked": checked, "total": len(files),
            "mismatches": mismatches, "missing": missing,
            "note": ("双副本逐文件 sha256 一致" if status == "ok" else
                     "双副本存在哈希差异，以版本目录为准并禁止冒充当前" if status == "mismatch" else
                     "工作镜像部分文件缺失，仅版本目录自校验通过")}


# 本地运行时派生产物：不属于云端定格数据，不进入版本目录与 manifest
# M-22：ref_group_log.json 为每日持续演进的派生日志（三副本独立备份），
# 若收入版本目录会随每次盘后回填漂移，导致 replica_consistency 失败，故排除。
VERSION_EXCLUDE = {"daily_verification.json", "ref_group_log.json", "hit_gene_model.json"}


def build_manifest(vdir: str, data_date: str, freeze_at: str, captured_at: str,
                   source: str = "cloud_frozen_snapshot") -> Dict[str, Any]:
    """按版本目录当前内容生成 manifest（sha256 不含自身，避免循环依赖）。"""
    files = {}
    for sub in ("data", "api"):
        base = os.path.join(vdir, sub)
        if not os.path.isdir(base):
            continue
        for dp, _, fns in os.walk(base):
            for fn in fns:
                if not fn.endswith(".json") or fn in VERSION_EXCLUDE:
                    continue
                p = os.path.join(dp, fn)
                rel = sub + "/" + os.path.relpath(p, base).replace(os.sep, "/")
                files[rel] = {"sha256": file_sha256(p), "size": os.path.getsize(p)}
    payload = json.dumps({k: v["sha256"] for k, v in sorted(files.items())},
                         sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    digest = hashlib.sha256(payload).hexdigest()
    gate_path = os.path.join(API_DIR, "ext_date-gate.json")
    gate = {}
    if os.path.isfile(gate_path):
        try:
            gate = json.loads(open(gate_path, encoding="utf-8").read())
        except Exception:
            pass
    return {
        "schema": "versioned_freeze_manifest/v1",
        "version": data_date + "@15:00",
        "data_date": data_date,
        "core_date": data_date,
        "freeze_at": freeze_at,
        "captured_at": captured_at,
        "phase_label": "收盘定格",
        "source": source,
        "authority": "cloud_space_storage",
        "replica_role": "read_only_mirror",
        "retention_trading_days": 3,
        "file_count": len(files),
        "manifest_sha256": digest,
        "date_gate": {"expected_date": gate.get("expected_date"),
                      "summary": gate.get("summary"), "problems": gate.get("problems"),
                      "model_allowed": gate.get("model_allowed")},
        "rule": "版本键=交易日@关键时点；秒级 captured_at 仅作采集时刻元数据；旧镜像只用于校验与归档回补，不冒充当前。",
        "files": files,
    }


def ensure_daily_version(phase: Dict[str, Any], verify_version_fn) -> Dict[str, Any]:
    """收盘定格后自动把当日云端工作镜像写入版本目录并生成 manifest（幂等）。"""
    vdir = os.path.join(VERSIONS_DIR, str(phase["data_date"]) + "@15:00")
    man_path = os.path.join(vdir, "manifest.json")
    if os.path.isfile(man_path):
        chk = verify_version_fn(vdir)
        if chk.get("ok"):
            return {"status": "exists", "version": os.path.basename(vdir),
                    "dual": dual_snapshot_check(vdir, load_manifest(vdir))}
    if not (phase.get("frozen") and phase.get("id") == "close"):
        return {"status": "not_due", "version": os.path.basename(vdir)}
    os.makedirs(os.path.join(vdir, "data"), exist_ok=True)
    os.makedirs(os.path.join(vdir, "api"), exist_ok=True)
    copied = 0
    for base, sub in ((DATA_DIR, "data"), (API_DIR, "api")):
        if not os.path.isdir(base):
            continue
        for dp, _, fns in os.walk(base):
            for fn in fns:
                if not fn.endswith(".json") or fn in VERSION_EXCLUDE:
                    continue
                src = os.path.join(dp, fn)
                rel = os.path.relpath(src, base)
                dst = os.path.join(vdir, sub, rel)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(src, dst)
                copied += 1
    man = build_manifest(vdir, phase["data_date"], phase["freeze_at"],
                         phase["server_time"])
    # M-22：统一走 atomic_io（唯一临时名 + fsync + 长度校验 + 重试）
    aio.atomic_write_json(man_path, man, indent=2)
    return {"status": "created", "version": os.path.basename(vdir),
            "copied": copied, "dual": dual_snapshot_check(vdir, man)}


def load_manifest(vdir: str) -> Optional[Dict[str, Any]]:
    p = os.path.join(vdir, "manifest.json")
    if not os.path.isfile(p):
        return None
    try:
        return json.loads(open(p, encoding="utf-8").read())
    except Exception:
        return None


def auxiliary_audit(phase: Dict[str, Any], cloud_get_fn=None) -> Dict[str, Any]:
    """第 13 项：辅助归档/增强层日期闸门，旧归档明确隔离，不冒充当前。"""
    expected = phase["data_date"]
    old_archives, missing_upstream = [], []
    for path, label in sorted(OLD_ARCHIVE_KEYS.items()):
        obj = None
        if cloud_get_fn is not None:
            try:
                r = cloud_get_fn(path, timeout=3.0)
                if r.status_code == 200 and r.content[:1] == b"{":
                    obj = r.json()
            except Exception:
                pass
        if obj is None:
            mp = mirror_relpath(path)
            if mp and os.path.isfile(mp):
                try:
                    obj = json.loads(open(mp, encoding="utf-8").read())
                except Exception:
                    pass
        mm = internal_date_mismatch(obj, path, expected)
        if mm.get("mismatch"):
            old_archives.append({"key": path, "label": label, "internal_date": mm["date"],
                                 "expected_date": expected, "status": "stale",
                                 "note": "历史归档（" + mm["date"] + "），非当前，前端已隔离标注"})
    for path, label in sorted(MISSING_UPSTREAM_KEYS.items()):
        mp = os.path.join(DATA_DIR, path[len("data/"):])
        obj = None
        if os.path.isfile(mp):
            try:
                obj = json.loads(open(mp, encoding="utf-8").read())
            except Exception:
                pass
        mm = internal_date_mismatch(obj, path, expected)
        if mm.get("mismatch"):
            missing_upstream.append({"key": path, "label": label, "internal_date": mm["date"],
                                     "expected_date": expected, "status": "pending",
                                     "note": "时点已过但当日未生成，拒绝把上一期内容当最新"})
    return {"old_archives": old_archives, "missing_upstream": missing_upstream,
            "stale_count": len(old_archives), "pending_count": len(missing_upstream),
            "expected_date": expected}
