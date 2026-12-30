#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""AI 自定义「最佳交易时机」标签引擎（旁路研究层）。

与旧的固定四状态（今日买入/明日买入/明日卖出/继续持有）不同：
  - 由 LLM 基于当日真实落盘的结构化数据，**自行定义**一套最佳交易时机标签集
    （分类名、badge 短时机文案、时间窗、方向、配色、全A归类规则）；
  - 并逐只研判重点候选「什么时候交易最好」（具体时间窗 + 引用输入字段的依据）；
  - 其余全 A 个股按 AI 给出的 rules 映射到自定义标签，保证全平台标识同步切换；
  - 幂等缓存（同日期 + 同时段 + 同上游签名直接复用）、异步刷新、不阻塞 API；
  - 任一失败不沿用旧判断：plan 与当前 date/phase/sig 不符即视为未就绪。

严格边界：不臆造新闻/公告/目标价/收益，不进入线上选池、概率与主模型，
核心模型、四因子、每日五股、49 份定格哈希与 42/42 镜像一律不动。
"""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import threading
import time
from typing import Any, Callable, Dict, List, Optional

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(BASE_DIR, "data")
PLAN_OUT = os.path.join(DATA_DIR, "ai_sim_plan.json")
CALL_LOG = os.path.join(DATA_DIR, "ai_sim_plan_calls.jsonl")
TZ8 = dt.timezone(dt.timedelta(hours=8))

sys.path.insert(0, BASE_DIR)
import engine.atomic_io as aio
import engine.ai_forecast as llm

_LOCK = threading.Lock()
_RUNNING = False
_LAST_CALL = 0.0
MIN_INTERVAL = 90.0          # 同一签名的最小重算间隔；force 可越过
MAX_TOKENS = 5200
TIMEOUT = 150

TONES = ("red", "amber", "green", "blue", "purple", "gray")
ACTIONS = ("buy", "sell", "wait")

SYSTEM_PROMPT = """你是严谨的 A 股短线「最佳交易时机」研究助理。

核心任务：不是套用固定四状态，而是**根据当天真实数据与当前交易时段，自行自定义一套「什么时候交易最好」的标签体系**，并逐只判断重点候选的最佳交易时间窗口。

只允许使用输入 JSON 中的结构化字段。严禁编造新闻、公告、政策、题材催化、目标价或收益承诺；不写真实下单指令，仅作观察时间窗研究；不使用「今日买入 / 明日买入 / 明日卖出 / 继续持有」这类固定四状态措辞。

只输出一个合法 JSON 对象（无 markdown、无解释文字），结构如下：
{
  "market_view": "≤60字，当日结构与当前时段的最佳操作节奏总述",
  "labels": [
    {"k":"英文唯一key", "name":"分类名(4~8字)", "short":"badge短时机文案(≤8字，必须含时机词，如 09:45低吸 / 明日竞价买 / 冲高兑现 / 回踩再看 / 暂观望)",
     "action":"buy|sell|wait", "window":"默认最佳交易时间窗", "tone":"red|amber|green|blue|purple|gray",
     "rule":"全A未逐只研判个股归入本类的条件"}
  ],
  "rules": {"pick945":"k", "pick1315":"k", "top5":"k", "ai_forecast":"k", "alpha_holds":"k", "alpha_watch":"k",
            "event_high":"k", "pattern_accel":"k", "four_factor":"k", "default":"k"},
  "picks": {"600000": {"k":"labels中的k", "window":"具体最佳交易时间窗(≤28字，含时段或触发条件)", "why":"引用输入字段的依据(≤48字)", "conf":0.7}}
}

硬性约束：
1) labels 定义 4~6 个，必须至少含 1 个 buy、1 个 sell、1 个 wait；name 与 short 都要体现「何时交易最好」，short 必须互不相同且尽量含明确时机词（09:45 / 10:00 / 13:15 / 尾盘 / 次日 / 回踩 / 冲高），不得复述固定四状态；
2) 结合 session.tradable：若当前不可下单（盘前/集合竞价/午休/收盘竞价/收盘结算/收盘定格/休市），所有 buy 类标签的 window 必须指向下一可下单时段，不得出现「立即/此刻买入」；
3) picks 必须覆盖输入 candidates 中的全部 code，不得新增、不得遗漏；每个 pick 的 k 必须在 labels 中；
4) rules 的每个 value 以及 default 必须是 labels 中已定义的 k；其中 rules.default **必须指向 action=wait 的标签**（无当日重点信号的全 A 个股默认观望待确认，不得默认标成买点或卖点）；
5) 核心名单（core=true）若带风险提示，不要在 picks 中降级为 sell 类，可在 why 中提示风险；
6) 仅作观察时间窗研究，不构成投资建议。"""


def _now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def load() -> Optional[Dict[str, Any]]:
    try:
        if not os.path.isfile(PLAN_OUT):
            return None
        with open(PLAN_OUT, encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def fresh(plan: Optional[Dict[str, Any]], payload: Dict[str, Any]) -> bool:
    """plan 必须与当前日期、阶段、上游签名逐项一致，否则禁止沿用。"""
    if not plan or not plan.get("ok") or not plan.get("labels") or not plan.get("rules"):
        return False
    sig = payload.get("sig") or ""
    return (plan.get("date") == payload.get("date")
            and plan.get("phase") == payload.get("phase")
            and plan.get("sig") == sig
            and bool(sig))


def _audit(entry: Dict[str, Any]) -> None:
    try:
        with open(CALL_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _clamp(s: Any, n: int) -> str:
    t = "".join(str(s or "").split())
    return t[:n]


def _normalize(parsed: Any, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """强校验 AI 输出，非法即丢弃，绝不落脏计划。"""
    if not isinstance(parsed, dict):
        return None
    raw_labels = parsed.get("labels")
    if not isinstance(raw_labels, list) or not (3 <= len(raw_labels) <= 8):
        return None
    labels: List[Dict[str, Any]] = []
    seen = set()
    for x in raw_labels:
        if not isinstance(x, dict):
            continue
        k = _clamp(x.get("k"), 24)
        if not k or k in seen:
            continue
        action = str(x.get("action") or "").strip().lower()
        if action not in ACTIONS:
            continue
        tone = str(x.get("tone") or "").strip().lower()
        if tone not in TONES:
            tone = {"buy": "amber", "sell": "green", "wait": "gray"}[action]
        name = _clamp(x.get("name"), 10)
        short = _clamp(x.get("short"), 9)
        if not name or not short:
            continue
        seen.add(k)
        labels.append({
            "k": k, "name": name, "short": short, "action": action,
            "window": _clamp(x.get("window"), 48), "tone": tone,
            "rule": _clamp(x.get("rule"), 60),
        })
    if len(labels) < 3 or not ({x["action"] for x in labels} >= {"buy", "sell", "wait"}):
        return None
    keys = set(seen)
    raw_rules = parsed.get("rules") if isinstance(parsed.get("rules"), dict) else {}
    first_wait = next((x["k"] for x in labels if x["action"] == "wait"), labels[-1]["k"])
    by_k_tmp = {x["k"]: x for x in labels}
    default = raw_rules.get("default")
    if default not in keys or by_k_tmp[default]["action"] != "wait":
        default = first_wait
    rules = {"default": default}
    for src in ("pick945", "pick1315", "top5", "ai_forecast", "alpha_holds", "alpha_watch",
                "event_high", "pattern_accel", "four_factor"):
        v = raw_rules.get(src)
        rules[src] = v if v in keys else default

    cands = {str(x.get("code")) for x in (payload.get("candidates") or []) if isinstance(x, dict) and x.get("code")}
    raw_picks = parsed.get("picks") if isinstance(parsed.get("picks"), dict) else {}
    picks: Dict[str, Dict[str, Any]] = {}
    for c in cands:
        p = raw_picks.get(c)
        if not isinstance(p, dict) or p.get("k") not in keys:
            continue
        try:
            conf = float(p.get("conf", 0.6))
        except Exception:
            conf = 0.6
        picks[c] = {
            "k": p["k"], "window": _clamp(p.get("window"), 40),
            "why": _clamp(p.get("why"), 70),
            "conf": round(max(0.0, min(1.0, conf)), 2), "ai": True,
        }
    # 候选覆盖率过低视作模型未按约束输出，直接丢弃
    if cands and len(picks) < max(1, int(len(cands) * 0.8)):
        return None
    used_short = set()
    for x in labels:
        if x["short"] in used_short:
            cand = _clamp(x["name"], 8)
            x["short"] = cand if cand not in used_short else _clamp(x["short"][:6] + x["name"][:2], 9)
        used_short.add(x["short"])
    return {
        "schema": "ai_sim_plan/v1", "ok": True,
        "date": payload.get("date"), "phase": payload.get("phase"),
        "sig": payload.get("sig"), "input_sig": payload.get("input_sig"),
        "session": payload.get("session"),
        "model": llm.DEFAULT_MODEL,
        "market_view": _clamp(parsed.get("market_view"), 100),
        "labels": labels, "rules": rules, "picks": picks,
        "coverage": round(len(picks) / len(cands), 4) if cands else 1.0,
        "candidate_count": len(cands),
        "generated_at": _now().isoformat(timespec="seconds"),
        "note": ("AI 自定义最佳交易时机标签（非固定四状态）· 仅基于当日真实落盘结构化数据生成；"
                 "重点候选逐只研判、其余全A按 AI 自定义规则归类；仅作观察时间窗研究，不自动交易、不构成投资建议"),
        "bypass_only": True, "model_unchanged": True,
    }


def generate(payload: Dict[str, Any], force: bool = False) -> Dict[str, Any]:
    """同步生成 AI 计划（仅由后台线程或手动 CLI 调用，不阻塞 API）。"""
    global _LAST_CALL
    plan = load()
    if not force and fresh(plan, payload):
        return {"status": "fresh", "plan": plan}
    t0 = time.time()
    if not force and t0 - _LAST_CALL < MIN_INTERVAL:
        return {"status": "throttled", "plan": plan}
    _LAST_CALL = t0
    keys = llm.load_keys()
    if not keys:
        return {"status": "error", "error": "no_api_key"}
    user = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    resp = None
    parsed = None
    err = ""
    for mi, model in enumerate((llm.DEFAULT_MODEL, llm.FALLBACK_MODEL)):
        resp, parsed = llm._invoke(SYSTEM_PROMPT, user, model, keys,
                                   max_tokens=MAX_TOKENS, timeout=TIMEOUT)
        norm = _normalize(parsed, payload) if parsed is not None else None
        if norm:
            norm["model"] = model
            norm["key_role"] = (resp or {}).get("key_role", "")
            aio.atomic_write_json(PLAN_OUT, norm)
            _audit({"ok": True, "date": payload.get("date"), "phase": payload.get("phase"),
                    "model": model, "key_role": norm.get("key_role", ""),
                    "sec": round(time.time() - t0, 2), "billed": (resp or {}).get("billed", 0),
                    "labels": len(norm["labels"]), "picks": len(norm["picks"]),
                    "generated_at": norm["generated_at"]})
            return {"status": "ok", "plan": norm}
        err = (resp or {}).get("error") or "invalid_json_or_schema"
        if mi == 0 and "401" not in str(err) and "403" not in str(err):
            break
    _audit({"ok": False, "date": payload.get("date"), "phase": payload.get("phase"),
            "sec": round(time.time() - t0, 2), "error": str(err)[:200],
            "generated_at": _now().isoformat(timespec="seconds")})
    return {"status": "error", "error": str(err)[:200]}


def ensure_async(payload_fn: Callable[[], Dict[str, Any]], force: bool = False) -> bool:
    """后台异步刷新；已有同签名计划立即返回 True，否则拉起单次守护线程。"""
    global _RUNNING
    try:
        payload = payload_fn()
    except Exception:
        return False
    if fresh(load(), payload):
        return True
    with _LOCK:
        if _RUNNING and not force:
            return False
        _RUNNING = True

    def _worker() -> None:
        global _RUNNING
        try:
            generate(payload, force=force)
        except Exception as e:  # noqa: BLE001
            _audit({"ok": False, "date": payload.get("date"), "phase": payload.get("phase"),
                    "error": "%s: %s" % (type(e).__name__, str(e)[:180]),
                    "generated_at": _now().isoformat(timespec="seconds")})
        finally:
            _RUNNING = False

    threading.Thread(target=_worker, name="ai-sim-llm", daemon=True).start()
    return False


if __name__ == "__main__":
    import engine.ai_sim_tag as tag
    r = generate(tag.plan_payload(), force=("--force" in sys.argv))
    d = r.get("plan") or load() or {}
    print(json.dumps({"status": r.get("status"), "error": r.get("error"),
                      "date": d.get("date"), "phase": d.get("phase"),
                      "labels": d.get("labels"), "rules": d.get("rules"),
                      "picks": len(d.get("picks") or {}), "coverage": d.get("coverage"),
                      "market_view": d.get("market_view"), "model": d.get("model")},
                     ensure_ascii=False, indent=2))
