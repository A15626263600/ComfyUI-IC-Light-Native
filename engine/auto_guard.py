"""自动回填 · 自动执行预测 · 自动核对内容更新（统一守护影子层）

由 daily_cycle.start_scheduler 每 20s 调用；内部节流，异常永不拖垮调度线程。
只做真实数据核对与自动补生成，不补造名单、不改动主模型/四因子/每日五股/09:45 精选。
"""
import hashlib
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from engine import atomic_io as aio
from engine import ai_forecast as af
from engine import event_risk as er

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
STATE_FILE = DATA_DIR / "auto_guard.json"
MIN_INTERVAL = 15.0
ERROR_COOLDOWN = {
    "no_api_key": 300.0,
    "llm_call_failed": 300.0,
    "parse_failed": 300.0,
    "invalid_output": 300.0,
    "budget_exceeded": 1800.0,
    "no_candidates": 120.0,
}
WATCH_FILES = [
    "data/alpha_signals.json",
    "data/ai_forecast.json",
    "data/event_risk.json",
    "snapshot/data/top5_log.json",
    "snapshot/data/ref_group_log.json",
    "snapshot/data/hit_gene_model.json",
    "snapshot/autogen/pick945.json",
    "snapshot/autogen/pick1315.json",
    "snapshot/data/pick945.json",
    "snapshot/data/pick1315.json",
]

_LAST: Dict[str, float] = {"t": 0.0}
_ERR_AT: Dict[str, float] = {}
_EVENT_RETRY_AT = 0.0


def _readj(path: Path) -> Optional[Dict[str, Any]]:
    try:
        d = json.loads(path.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _file_sig(path: Path) -> str:
    try:
        b = path.read_bytes()
        return "%s:%d" % (hashlib.sha256(b).hexdigest()[:12], len(b))
    except Exception:
        return ""


def _target_day(now) -> str:
    return af.latest_candidate_day() or af._data_day(now) or ""


def _check_forecast(now, keys: List[Dict[str, str]], last: Dict[str, Any]) -> Dict[str, Any]:
    d = _target_day(now)
    if not d:
        return {"status": "no_candidates", "auto": True, "error": "no_candidates",
                "hint": "当日暂无候选，等选股落盘后自动执行"}
    ci = af._collect(d)
    cands = ci.get("candidates") or []
    if not cands:
        return {"status": "no_candidates", "date": d, "auto": True, "error": "no_candidates"}

    system, user, _ = af._build_prompt(d, cands, ci.get("market") or {})
    sig = af._sig(system + "\n" + user, af.DEFAULT_MODEL, d)
    out_path = DATA_DIR / "ai_forecast" / (d.replace("-", "") + ".json")
    doc = _readj(out_path)
    latest = _readj(af.LATEST)
    fresh = bool(doc and doc.get("ok") and doc.get("items")
                 and doc.get("input_sig") == sig
                 and latest and latest.get("input_sig") == sig
                 and latest.get("items"))
    if fresh:
        return {"status": "ok", "auto": True, "date": d, "target_date": doc.get("target_date"),
                "generated_at": doc.get("generated_at"), "input_sig": sig,
                "items": len(doc.get("items") or []), "key_role": doc.get("key_role"),
                "backfilled": False, "changed": (last.get("forecast") or {}).get("input_sig") != sig}

    if not keys:
        return {"status": "waiting_key", "auto": True, "date": d, "input_sig": sig,
                "error": "no_api_key", "hint": "写入 /workspace/.llm_info_key（0600）后自动执行，无需重启"}

    err = (last.get("forecast") or {}).get("error") or ""
    cool = ERROR_COOLDOWN.get(err, 0.0)
    if err and _ERR_AT.get(err, 0.0) and time.time() - _ERR_AT[err] < cool:
        return {"status": "retrying", "auto": True, "date": d, "input_sig": sig,
                "error": err, "retry_in_sec": round(cool - (time.time() - _ERR_AT[err]), 1)}

    try:
        with af._AUTO_LOCK:
            res = af.run(day=d, force=False, now=now)
    except Exception as e:  # noqa: BLE001
        res = {"ok": False, "error": "exception:" + type(e).__name__}

    if isinstance(res, dict) and res.get("ok") and res.get("items"):
        _ERR_AT.clear()
        return {"status": "filled", "auto": True, "date": d,
                "target_date": res.get("target_date"), "generated_at": res.get("generated_at"),
                "input_sig": res.get("input_sig") or sig, "items": len(res.get("items") or []),
                "key_role": res.get("key_role"), "backfilled": True,
                "changed": (last.get("forecast") or {}).get("input_sig") != (res.get("input_sig") or sig)}
    e = str((res or {}).get("error") or "unknown")
    _ERR_AT[e] = time.time()
    return {"status": "error", "auto": True, "date": d, "input_sig": sig,
            "error": e, "backfilled": False}


def _check_event_risk(now, keys: List[Dict[str, str]], last: Dict[str, Any]) -> Dict[str, Any]:
    global _EVENT_RETRY_AT
    doc = _readj(DATA_DIR / "event_risk.json") or {}
    mode = doc.get("mode") or "local_rules"
    n_ev = len(doc.get("events") or [])
    n_rk = len(doc.get("risks") or [])
    base = {"mode": mode, "generated_at": doc.get("generated_at"),
            "events": n_ev, "risks": n_rk, "auto": True, "backfilled": False}
    if mode == "llm" and n_rk:
        return dict(base, status="ok", changed=(last.get("event_risk") or {}).get("mode") != "llm")
    if not keys:
        return dict(base, status="waiting_key", error="no_api_key")
    if time.time() < _EVENT_RETRY_AT:
        return dict(base, status="retrying", retry_in_sec=round(_EVENT_RETRY_AT - time.time(), 1))
    try:
        res = er.analyze(force=True)
        m = res.get("mode") or "local_rules"
        return {"status": "filled" if m == "llm" else "fallback", "auto": True,
                "mode": m, "generated_at": res.get("generated_at"),
                "events": len(res.get("events") or []), "risks": len(res.get("risks") or []),
                "backfilled": True, "changed": (last.get("event_risk") or {}).get("mode") != m}
    except Exception as e:  # noqa: BLE001
        _EVENT_RETRY_AT = time.time() + 300.0
        return dict(base, status="error", error=type(e).__name__)


def _watch() -> Dict[str, str]:
    return {p: _file_sig(BASE_DIR / p) for p in WATCH_FILES}


def tick(now=None, force: bool = False) -> Dict[str, Any]:
    """自动回填/自动执行预测/自动核对内容更新；返回本轮状态快照。"""
    if not force and time.time() - _LAST["t"] < MIN_INTERVAL:
        return _readj(STATE_FILE) or {"status": "throttled"}
    _LAST["t"] = time.time()
    last = _readj(STATE_FILE) or {}
    keys = af.load_keys()
    # 密钥热加载：文件写入后无需重启即可被 load_keys() 读到
    fc = _check_forecast(now, keys, last)
    ev = _check_event_risk(now, keys, last)
    watch = _watch()
    prev_watch = last.get("watch") or {}
    changes = [p for p, s in watch.items() if s and prev_watch.get(p) != s]
    if (last.get("forecast") or {}).get("input_sig") != fc.get("input_sig"):
        changes.append("ai_forecast.input_sig")
    if (last.get("event_risk") or {}).get("mode") != ev.get("mode"):
        changes.append("event_risk.mode:" + str(ev.get("mode")))
    try:
        pk = er.collect_all_picks()
        total, missing = len(pk.get("stocks") or []), 0
        for s in (pk.get("stocks") or []):
            if not s.get("concepts"):
                missing += 1
    except Exception:
        total, missing = 0, 0
    core = {"forecast": fc.get("input_sig"), "forecast_at": fc.get("generated_at"),
            "event_mode": ev.get("mode"), "event_at": ev.get("generated_at"),
            "watch": watch, "total": total, "missing": missing}
    revision = hashlib.sha256(json.dumps(core, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:12]
    doc = {
        "ok": True,
        "revision": revision,
        "prev_revision": last.get("revision"),
        "updated": bool(last.get("revision") and last.get("revision") != revision),
        "checked_at": af._now(now).isoformat(timespec="seconds"),
        "keys": {"count": len(keys), "roles": [k.get("role") for k in keys]},
        "forecast": fc,
        "event_risk": ev,
        "content": {"total_unique": total, "concepts_missing": missing,
                    "watch": watch, "changed_files": changes},
        "changes": changes,
        "auto": {"enabled": True, "interval_sec": int(MIN_INTERVAL), "hot_key": True,
                 "no_api_key_retry_sec": int(ERROR_COOLDOWN["no_api_key"])},
    }
    try:
        aio.atomic_write_json(str(STATE_FILE), doc, indent=2)
    except Exception as e:  # noqa: BLE001
        doc["write_error"] = type(e).__name__
    return doc


if __name__ == "__main__":
    print(json.dumps(tick(force=True), ensure_ascii=False, indent=2))
