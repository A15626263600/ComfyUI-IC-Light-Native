# -*- coding: utf-8 -*-
"""上游链接恢复后的当日镜像增量同步（2026-12-30）

职责边界：
  1) 仅从 server.py 的 UPSTREAM / SHARECODE 读取最新 42 份公开数据，
     按 MANIFEST 原有路径映射写回 snapshot/mirror/，不改动任何本地引擎/
     当日可写层（snapshot/autogen/、data/alpha_shadow.json、AI 标签）。
  2) 内容哈希一致即跳过，仅原子写入真实变化的文件；日期倒退一律拒绝覆盖。
  3) 同步后重算 MANIFEST.json 的 sha256 / size，保持 42/42 校验通过。
  4) 文件锁 + 冷却 + 异常隔离：上游瞬时不可用不影响本地镜像与页面。
"""
import concurrent.futures
import datetime as dt
import fcntl
import hashlib
import json
import os
import time
from typing import Any, Dict, Optional, Tuple

import requests

try:
    from engine import atomic_io as aio
except ImportError:
    import atomic_io as aio

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MIRROR = os.path.join(BASE_DIR, "snapshot", "mirror")
MANIFEST = os.path.join(MIRROR, "MANIFEST.json")
LOCK_FILE = "/tmp/workbuddy-upstream-sync.lock"
COOLDOWN = 300.0  # 上游状态接口带 now/server_time 时间戳，5 分钟节流避免 MANIFEST 频繁抖动
TIMEOUT = 15.0
TZ8 = dt.timezone(dt.timedelta(hours=8))

_STATE: Dict[str, Any] = {"at": 0.0, "res": None}


def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def upstream_path(key: str) -> str:
    """镜像键名 → 上游真实 URL 路径。"""
    if key.startswith("api/ext_"):
        return "api/ext/" + key[len("api/ext_"):-5]
    if key.startswith("api/enhance_"):
        return "api/enhance/" + key[len("api/enhance_"):-5]
    if key == "api/status.json":
        return "api/status"
    if key.startswith("api/") and key.endswith(".json"):
        return key[:-5]
    return key


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _acquire_lock():
    fd = open(LOCK_FILE, "w")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except OSError:
        fd.close()
        return None


def _latest_prediction(obj: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(obj, dict) or not isinstance(obj.get("predictions"), list):
        return None
    return obj["predictions"][-1] if obj["predictions"] else None


def sync(upstream: str, sharecode: str, force: bool = False) -> Dict[str, Any]:
    """把上游 42 份数据增量同步到 snapshot/mirror/ 并重算 MANIFEST。"""
    if not upstream:
        return {"ok": False, "status": "upstream_disabled"}
    t0 = time.time()
    now = bj_now()
    if not force and _STATE["res"] and t0 - _STATE["at"] < COOLDOWN:
        hit = dict(_STATE["res"])
        hit["cache"] = "hit"
        return hit
    lock = _acquire_lock()
    if lock is None:
        return {"ok": False, "status": "busy"}
    try:
        with open(MANIFEST, "r", encoding="utf-8") as f:
            man = json.load(f)
        old_files = man.get("files") or {}
        keys = sorted(old_files)
        base = upstream.rstrip("/")
        sc = {"sharecode": sharecode} if sharecode else {}

        def fetch(key: str) -> Tuple[str, Optional[bytes], str]:
            url = base + "/" + upstream_path(key)
            try:
                r = requests.get(url, params=sc, timeout=TIMEOUT,
                                 headers={"User-Agent": "Mozilla/5.0"})
                if r.status_code != 200:
                    return key, None, "http_" + str(r.status_code)
                raw = r.content
                json.loads(raw.decode("utf-8"))
                return key, raw, "ok"
            except Exception as e:  # noqa: BLE001
                return key, None, type(e).__name__

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            fetched = list(ex.map(fetch, keys))

        old_top5 = None
        old_top5_fp = os.path.join(MIRROR, "data", "top5_log.json")
        if os.path.isfile(old_top5_fp):
            try:
                old_top5 = _latest_prediction(json.loads(open(old_top5_fp, "r", encoding="utf-8").read()))
            except Exception:
                pass

        updated, unchanged, failed = [], [], {}
        new_files: Dict[str, Any] = {}
        for key, raw, status in fetched:
            cur = old_files.get(key) or {}
            fp = os.path.join(MIRROR, *key.split("/"))
            if raw is None:
                failed[key] = status
                if cur.get("sha256"):
                    new_files[key] = cur
                continue
            # 日期倒退保护：每日五股最新一期不得早于本地已有最新一期
            if key == "data/top5_log.json" and old_top5:
                newest = _latest_prediction(json.loads(raw.decode("utf-8")))
                if newest and newest.get("base_date", "") < str(old_top5.get("base_date") or ""):
                    failed[key] = "date_regression_blocked"
                    new_files[key] = cur
                    continue
            digest = _sha(raw)
            if digest == cur.get("sha256") and os.path.isfile(fp):
                unchanged.append(key)
                new_files[key] = cur
                continue
            os.makedirs(os.path.dirname(fp), exist_ok=True)
            aio.atomic_write(fp, raw)
            updated.append(key)
            new_files[key] = {"sha256": digest, "size": len(raw)}

        new_man = {
            "version": 1,
            "created_at": now.isoformat(timespec="seconds"),
            "source": "upstream_full_mirror_" + now.strftime("%Y%m%d"),
            "upstream": base,
            "count": len(new_files),
            "files": new_files,
        }
        aio.atomic_write_json(MANIFEST, new_man, indent=2)
        top5 = _latest_prediction(json.loads(open(old_top5_fp, "r", encoding="utf-8").read())) \
            if os.path.isfile(old_top5_fp) else None
        res = {
            "ok": not failed, "status": "synced" if updated else "fresh",
            "checked_at": now.isoformat(timespec="seconds"),
            "upstream": base, "total": len(keys),
            "updated": updated, "updated_n": len(updated),
            "unchanged_n": len(unchanged), "failed": failed,
            "top5_latest": ({"base_date": top5.get("base_date"),
                             "target_date": top5.get("target_date"),
                             "created_at": top5.get("created_at")} if top5 else None),
            "elapsed_sec": round(time.time() - t0, 2),
        }
        _STATE.update({"at": time.time(), "res": res})
        return res
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN)
        except Exception:
            pass
        try:
            lock.close()
        except Exception:
            pass
