# -*- coding: utf-8 -*-
"""zzshare SDK 运行时自举（平台优先级最高、缺则自动安装、失败绝不影响平台）。

设计边界：
  * 平台启动 / 每次请求只做「廉价探测」（30s 缓存），缺失时后台线程尝试安装，绝不阻塞请求；
  * 安装源按优先级自动尝试（可配置“链接”）：
      1) 环境变量 ZZSHARE_WHEEL_URL —— 直链 wheel / whl 文件（http(s) 链接或本地路径）
      2) 环境变量 ZZSHARE_INDEX_URL —— 指定 pip 索引链接
      3) 本地离线包 /workspace/concept_sidecar/vendor[/wheels]/zzshare-*.whl
      4) 本机 pip 默认源（pip config，当前为腾讯镜像）
      5) 显式镜像兜底 https://mirrors.tencent.com/pypi/simple/ 与 https://pypi.org/simple/
  * 任何一步失败都只记状态（/workspace/.zzshare_runtime.json），不抛异常、不影响平台接口与页面；
  * 失败后冷却 ZZSHARE_RETRY_SEC（默认 1800s）再自动重试，也可用 /api/ext/zzshare-env?retry=1 手动触发；
  * 只安装 zzshare 本体（--no-deps，依赖 pandas/requests 平台已具备），不升级/不卸载其它包。
"""
from __future__ import annotations

import datetime as dt
import glob
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

try:
    from engine import atomic_io as aio
except ImportError:  # 允许直接以脚本运行本模块
    import atomic_io as aio

DEFAULT_STATE_FILE = "/workspace/.zzshare_runtime.json"


def _state_file() -> str:
    return os.environ.get("ZZSHARE_STATE_FILE") or DEFAULT_STATE_FILE


def _retry_sec() -> float:
    try:
        return float(os.environ.get("ZZSHARE_RETRY_SEC") or 1800)
    except (TypeError, ValueError):
        return 1800.0


def _install_timeout() -> float:
    try:
        return float(os.environ.get("ZZSHARE_INSTALL_TIMEOUT") or 120)
    except (TypeError, ValueError):
        return 120.0


OFFLINE_WHEEL_DIRS = [
    "/workspace/concept_sidecar/vendor/wheels",
    "/workspace/concept_sidecar/vendor",
]
FALLBACK_INDEXES = [
    ("tencent_mirror", "https://mirrors.tencent.com/pypi/simple/"),
    ("pypi_public", "https://pypi.org/simple/"),
]

_PROBE_TTL = 30.0
_PROBE_CACHE: Dict[str, Any] = {"t": 0.0, "val": None}
_INSTALLING = threading.Event()
_STATE_LOCK = threading.Lock()


def _now_iso() -> str:
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")


# ---------------------------------------------------------------- 探测
def probe(fresh: bool = False) -> Optional[Dict[str, Any]]:
    """检测 zzshare 是否可用；异常一律当作未安装。结果缓存 30s。"""
    try:
        _mk = os.environ.get("ZZSHARE_SELFTEST_MARKER")
        if _mk and os.path.exists(_mk):
            return {"version": "9.9.9-selftest", "location": _mk}
        if os.environ.get("ZZSHARE_FORCE_MISSING") == "1":
            return None
        if os.environ.get("ZZSHARE_FORCE_PRESENT") == "1":
            return {"version": "0.0.0-selftest", "location": "selftest"}
        if not fresh and time.time() - float(_PROBE_CACHE.get("t") or 0) < _PROBE_TTL:
            return _PROBE_CACHE.get("val")
        import importlib.util
        spec = importlib.util.find_spec("zzshare")
        if spec is None:
            val = None
        else:
            ver = None
            try:
                from importlib import metadata
                ver = metadata.version("zzshare")
            except Exception:
                try:
                    import zzshare  # noqa: F401
                    ver = getattr(zzshare, "__version__", None)
                except Exception:
                    ver = None
            loc = getattr(spec, "origin", None) or ""
            val = {"version": str(ver or "unknown"), "location": loc}
        _PROBE_CACHE.update({"t": time.time(), "val": val})
        return val
    except Exception:
        return None


# ---------------------------------------------------------------- 状态落盘
def load_state() -> Dict[str, Any]:
    try:
        with open(_state_file(), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:
        return {}


def save_state(st: Dict[str, Any]) -> None:
    try:
        # M-22：统一走 atomic_io（唯一临时名 + fsync + 长度校验 + 重试）
        aio.atomic_write_json(_state_file(), st, indent=2, retries=3)
    except Exception:
        pass


# ---------------------------------------------------------------- 安装源
def _pip_prefix() -> List[str]:
    pb = (os.environ.get("ZZSHARE_PIP_BIN") or "").strip()
    if pb:
        return [pb]
    return [sys.executable, "-m", "pip"]


def candidates() -> List[Tuple[str, List[str]]]:
    """按优先级返回 (来源标签, pip 参数) 列表。链接均来自环境变量或公开源，不写死密钥。"""
    out: List[Tuple[str, List[str]]] = []
    wheel = (os.environ.get("ZZSHARE_WHEEL_URL") or "").strip()
    if wheel:
        out.append(("direct_link", [wheel]))
    idx = (os.environ.get("ZZSHARE_INDEX_URL") or "").strip()
    if idx:
        out.append(("index_link", ["-i", idx, "zzshare"]))
    for d in OFFLINE_WHEEL_DIRS:
        for whl in sorted(glob.glob(os.path.join(d, "zzshare-*.whl"))):
            out.append(("local_wheel", [whl]))
    out.append(("pip_default", ["zzshare"]))
    for label, url in FALLBACK_INDEXES:
        out.append((label, ["-i", url, "zzshare"]))
    return out


def _pip_env() -> Dict[str, str]:
    env = dict(os.environ)
    env["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    env["PIP_NO_INPUT"] = "1"
    env["PIP_DEFAULT_TIMEOUT"] = "15"
    return env


def _run_one(label: str, args: List[str], timeout: float) -> Tuple[bool, str]:
    cmd = _pip_prefix() + ["install", "--no-deps", "--disable-pip-version-check",
                           "--no-input", "-q"] + args
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout,
                            env=_pip_env())
        if cp.returncode == 0:
            return True, ""
        msg = (cp.stderr or cp.stdout or "").strip().replace("\n", " ")[-180:]
        return False, f"rc={cp.returncode} {msg}"
    except subprocess.TimeoutExpired:
        return False, "timeout"
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {str(e)[:140]}"


# ---------------------------------------------------------------- 安装
def _attempt_install(timeout: Optional[float] = None) -> Dict[str, Any]:
    if _INSTALLING.is_set():
        return status()
    _INSTALLING.set()
    try:
        st = load_state()
        now_ts = time.time()
        st.update({
            "status": "installing",
            "installed": False,
            "auto_install": True,
            "last_attempt": _now_iso(),
            "last_attempt_ts": now_ts,
            "attempts": int(st.get("attempts") or 0) + 1,
        })
        save_state(st)
        budget = float(timeout or _install_timeout())
        deadline = time.time() + budget
        errs: List[Dict[str, str]] = []
        for label, args in candidates():
            remain = deadline - time.time()
            if remain <= 2:
                errs.append({"source": label, "error": "budget_exhausted"})
                break
            ok, err = _run_one(label, args, min(remain, 90.0))
            if ok:
                # 让新装的包立即对当前进程可见
                try:
                    import importlib
                    importlib.invalidate_caches()
                except Exception:
                    pass
                p = probe(fresh=True)
                if p is None and os.environ.get("ZZSHARE_FORCE_PRESENT") == "1":
                    p = {"version": "0.0.0-selftest", "location": "selftest"}
                if p is not None:
                    st.update({
                        "status": "installed",
                        "installed": True,
                        "version": p.get("version"),
                        "location": p.get("location"),
                        "source": label,
                        "error": None,
                        "errors": [],
                        "last_success": _now_iso(),
                    })
                    save_state(st)
                    r = status()
                    r.update({"status": "installed", "installed": True,
                              "version": p.get("version"), "location": p.get("location"),
                              "source": label, "error": None, "errors": []})
                    return r
                errs.append({"source": label, "error": "pip_rc0_but_not_importable"})
            else:
                errs.append({"source": label, "error": err})
        err_txt = "; ".join(f"{e['source']}: {e['error']}" for e in errs)[-600:]
        st.update({
            "status": "failed",
            "installed": False,
            "error": err_txt,
            "errors": errs,
        })
        save_state(st)
        r = status()
        r.update({"status": "failed", "installed": False, "error": err_txt,
                  "errors": errs, "attempts": int(st.get("attempts") or 0)})
        return r
    except Exception as e:  # noqa: BLE001
        # 自举失败绝不外抛
        try:
            st = load_state()
            st.update({"status": "failed", "installed": False,
                       "error": f"bootstrap_internal: {type(e).__name__}: {str(e)[:180]}"})
            save_state(st)
        except Exception:
            pass
        return status()
    finally:
        _INSTALLING.clear()


def ensure(block: bool = False, force: bool = False,
           timeout: Optional[float] = None) -> Dict[str, Any]:
    """确保 zzshare 可用：已装直接返回；缺失则（后台/阻塞）自动安装；任何异常吞掉。"""
    try:
        p = probe()
        st = load_state()
        if p is not None:
            if (st.get("installed") is not True or st.get("status") != "present"
                    or st.get("version") != p.get("version")):
                st.update({
                    "status": "present",
                    "installed": True,
                    "version": p.get("version"),
                    "location": p.get("location"),
                    "auto_install": True,
                    "error": None,
                    "checked_at": _now_iso(),
                })
                if not st.get("source"):
                    st["source"] = "preinstalled"
                save_state(st)
            return status()
        # 未安装
        if _INSTALLING.is_set():
            return status()
        if not force and st.get("status") == "failed":
            last = float(st.get("last_attempt_ts") or 0)
            if time.time() - last < _retry_sec():
                return status()
        if block:
            return _attempt_install(timeout=timeout)
        threading.Thread(target=_attempt_install, kwargs={"timeout": timeout},
                         daemon=True, name="zzshare-autoboot").start()
        return status()
    except Exception:  # noqa: BLE001
        return status()


def status() -> Dict[str, Any]:
    """结构化运行态（供接口/状态条/排障查看），永不抛异常。"""
    try:
        p = probe()
        st = load_state()
        if p is not None:
            installed, version, location = True, p.get("version"), p.get("location")
            if st.get("status") in (None, "", "missing"):
                st["status"] = "present"
        else:
            installed, version, location = False, None, None
            if _INSTALLING.is_set():
                st["status"] = "installing"
            elif st.get("status") not in ("failed", "installing"):
                st["status"] = "missing"
        cooldown = 0
        if not installed and st.get("status") == "failed":
            remain = _retry_sec() - (time.time() - float(st.get("last_attempt_ts") or 0))
            cooldown = int(max(0, remain))
        return {
            "installed": installed,
            "version": version,
            "location": location,
            "status": st.get("status") or ("present" if installed else "missing"),
            "auto_install": True,
            "source": st.get("source"),
            "last_attempt": st.get("last_attempt"),
            "last_success": st.get("last_success"),
            "attempts": int(st.get("attempts") or 0),
            "error": st.get("error"),
            "errors": st.get("errors") or [],
            "retry_after_sec": cooldown,
            "install_sources": [c[0] for c in candidates()],
            "state_file": _state_file(),
            "platform_impact": "none",
            "checked_at": _now_iso(),
        }
    except Exception as e:  # noqa: BLE001
        return {"installed": False, "status": "unknown", "auto_install": True,
                "error": f"{type(e).__name__}: {str(e)[:120]}", "platform_impact": "none"}


# ---------------------------------------------------------------- 自测
def _self_test() -> None:
    import tempfile
    tmp = tempfile.mkdtemp(prefix="zzboot_")
    old_env = dict(os.environ)
    try:
        os.environ["ZZSHARE_STATE_FILE"] = os.path.join(tmp, "state.json")
        # 1) 模拟 pip 不存在/失败：判定失败、不抛异常、进入冷却
        os.environ["ZZSHARE_FORCE_MISSING"] = "1"
        os.environ.pop("ZZSHARE_FORCE_PRESENT", None)
        os.environ["ZZSHARE_RETRY_SEC"] = "3600"
        fail_pip = os.path.join(tmp, "pip_fail.sh")
        open(fail_pip, "w").write("#!/bin/sh\necho 'no network' >&2\nexit 3\n")
        os.chmod(fail_pip, 0o755)
        os.environ["ZZSHARE_PIP_BIN"] = fail_pip
        _PROBE_CACHE.update({"t": 0.0, "val": None})
        s1 = ensure(block=True, force=True, timeout=10)
        assert s1["status"] == "failed" and s1["installed"] is False, s1
        assert "rc=3" in (s1["error"] or ""), s1
        n_attempts = s1["attempts"]
        # 冷却期内再次 ensure 不再重试
        s2 = ensure(block=False)
        assert s2["attempts"] == n_attempts, (s2["attempts"], n_attempts)
        assert s2["platform_impact"] == "none"
        # 2) 模拟成功：假 pip 写入安装完成标记，探测立即可见 → 状态 installed
        marker = os.path.join(tmp, "installed.marker")
        ok_pip = os.path.join(tmp, "pip_ok.sh")
        open(ok_pip, "w").write(
            "#!/bin/sh\necho ok > \"" + marker + "\"\nexit 0\n")
        os.chmod(ok_pip, 0o755)
        os.environ["ZZSHARE_PIP_BIN"] = ok_pip
        os.environ["ZZSHARE_SELFTEST_MARKER"] = marker
        os.environ["ZZSHARE_FORCE_MISSING"] = "1"
        _PROBE_CACHE.update({"t": 0.0, "val": None})
        s3 = ensure(block=True, force=True, timeout=10)
        assert s3["installed"] is True and s3["status"] == "installed", s3
        assert s3["source"] == "pip_default", s3
        assert s3["version"] == "9.9.9-selftest", s3
        print("zzshare_bootstrap self-test OK: missing->auto install(failed,cooldown,no-raise) + success->installed, platform_impact=none")
    finally:
        for k in list(os.environ):
            if k not in old_env:
                os.environ.pop(k, None)
        os.environ.clear()
        os.environ.update(old_env)
        _PROBE_CACHE.update({"t": 0.0, "val": None})


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        _self_test()
    else:
        print(json.dumps(ensure(block=True), ensure_ascii=False, indent=2))
