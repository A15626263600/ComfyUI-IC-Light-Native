# -*- coding: utf-8 -*-
"""服务端自动重跑当日盘中选股（复用页面同一套 14 因子模型，零算法漂移）

原理：用无头 Chromium 打开本地平台，等待 window.__appAuto.ready() 后调用页面原生
p945Generate(session, false)；生成结果经 /api/picks/store 严格当日校验后原子写入
snapshot/autogen/，与 42/42 只读镜像完全隔离。

约束：
  - 仅交易日规定时点之后运行；已有当日有效快照绝不重复覆盖；
  - 文件锁 + 失败冷却 + 每日次数上限，异常不拖垮调度线程；
  - 不修改核心模型、四因子、每日五股、49 份定格哈希与任何已落盘定格名单。
"""
import datetime as dt
import fcntl
import json
import os
import time
from typing import Any, Dict, Optional

from engine import open_check

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AUTOGEN = os.path.join(BASE_DIR, "snapshot", "autogen")
LOCK_FILE = "/tmp/workbuddy-autorerun.lock"
SESSION_DUE = {"0945": 9 * 60 + 45, "1315": 13 * 60 + 15}
BASE_URL = os.environ.get("APP_BASE_URL", "http://127.0.0.1:3000")
SHARECODE = os.environ.get("APP_SHARECODE", "EHTHJ7GXEU")
COOLDOWN = 60.0
MAX_TRIES_PER_DAY = 3

_STATE: Dict[str, Any] = {"err_at": 0.0, "day": "", "tries": 0}


def _path(session: str) -> str:
    return os.path.join(AUTOGEN, "pick945.json" if session == "0945" else "pick1315.json")


def _fresh(session: str, day: str) -> bool:
    try:
        with open(_path(session), "r", encoding="utf-8") as f:
            d = json.load(f)
        return (isinstance(d, dict) and str(d.get("latest_date")) == day
                and isinstance(d.get("picks"), list) and len(d["picks"]) > 0
                and not (d.get("_veto") or {}).get("stale"))
    except Exception:
        return False


def _acquire_lock():
    fd = open(LOCK_FILE, "w")
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fd
    except OSError:
        fd.close()
        return None


def run_session(session: str, now: Optional[dt.datetime] = None, force: bool = False) -> Dict[str, Any]:
    """按时点自动重跑某场次；返回 {ok, status, ...}。"""
    if session not in SESSION_DUE:
        return {"ok": False, "status": "invalid_session"}
    n = now or open_check.bj_now()
    today = n.date().isoformat()
    hm = n.hour * 60 + n.minute
    if not open_check.is_trading_day(today):
        return {"ok": False, "status": "not_trading_day"}
    if hm < SESSION_DUE[session]:
        return {"ok": False, "status": "before_due", "due": SESSION_DUE[session]}
    if not force and _fresh(session, today):
        return {"ok": True, "status": "already_fresh", "date": today, "session": session}

    lock = _acquire_lock()
    if lock is None:
        return {"ok": False, "status": "busy"}
    t0 = time.time()
    try:
        # 双检：等锁期间可能已有其他进程写入当日快照
        if not force and _fresh(session, today):
            return {"ok": True, "status": "already_fresh", "date": today, "session": session}
        from playwright.sync_api import sync_playwright
        url = BASE_URL + "/?sharecode=" + SHARECODE
        with sync_playwright() as p:
            kw = {"headless": True,
                  "args": ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"]}
            if os.path.isfile("/usr/bin/chromium"):
                kw["executable_path"] = "/usr/bin/chromium"
            browser = p.chromium.launch(**kw)
            try:
                pg = browser.new_page()
                pg.goto(url, wait_until="load", timeout=45000)
                pg.wait_for_function(
                    "window.__appAuto && window.__appAuto.ready()", timeout=30000)
                pg.evaluate("(s) => window.__appAuto.generate(s, false)", session)
            finally:
                browser.close()
        ok = _fresh(session, today)
        return {"ok": ok, "status": "generated" if ok else "generate_failed",
                "session": session, "date": today, "elapsed_sec": round(time.time() - t0, 2),
                "source": "headless_page_model"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "status": "error:" + type(e).__name__,
                "error": str(e)[:180], "session": session, "date": today,
                "elapsed_sec": round(time.time() - t0, 2)}
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN)
        except Exception:
            pass
        try:
            lock.close()
        except Exception:
            pass


def tick(now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """由 daily_cycle 每 20s 调用：开盘核查 + 缺失场次自动重跑（带冷却/次数上限）。"""
    n = now or open_check.bj_now()
    day = n.date().isoformat()
    rep = open_check.check(n)
    if not rep["trading_day"]:
        return {"ok": True, "status": "not_trading_day", "open_check": rep}
    if _STATE["day"] != day:
        _STATE.update({"day": day, "tries": 0, "err_at": 0.0})
    if _STATE["err_at"] and time.time() - _STATE["err_at"] < COOLDOWN:
        return {"ok": True, "status": "cooldown", "open_check": rep}
    sessions = rep.get("auto_rerun") or []
    if not sessions:
        return {"ok": True, "status": "fresh", "open_check": rep}
    if _STATE["tries"] >= MAX_TRIES_PER_DAY:
        return {"ok": False, "status": "retry_limit", "open_check": rep}
    _STATE["tries"] += 1
    results = []
    for s in sessions:
        r = run_session(s, now=n)
        results.append(r)
        if not r.get("ok"):
            _STATE["err_at"] = time.time()
            break
    return {"ok": all(r.get("ok") for r in results), "status": "rerun",
            "results": results, "open_check": open_check.check(n)}


if __name__ == "__main__":
    import sys
    s = sys.argv[1] if len(sys.argv) > 1 else "1315"
    print(json.dumps(run_session(s, force="--force" in sys.argv), ensure_ascii=False, indent=2))
