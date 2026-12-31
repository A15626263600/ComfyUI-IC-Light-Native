#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""AI 预测影子层（M-24）。

定位：调用外部 OpenAI 兼容网关（小力孩AI，https://www.ygxnhzy.cn/v1），
每日盘后对平台“当日候选”（05 全A五股 / 05 五股主板 / 05 09:45 / 05 13:15 /
06 连板持仓，去重）做「下一交易日」结构化研判。严格影子层：
- 不改主组 / 主模型 / 命中规律 / 线上权重；
- 只落独立 JSON（data/ai_forecast/<YYYYMMDD>.json + data/ai_forecast.json）与调用审计；
- 研判只基于输入里的结构化数据，不补造新闻/公告，不构成投资建议。

调用优化（本模块内置）：
- 批量：全部候选一次请求（非逐只调用）；
- 省算力：JSON 输出模式 + thinking=disabled（实测 reasoning_tokens=0）；
- 幂等缓存：input_sig（prompt+model+date）相同直接复用当日结果，不重复计费；
- 预算护栏：当日累计 billed_credits 超限即拒绝调用；
- 稳定性：429/5xx/超时退避重试，4xx 不重试；超时 120s；
- 输出校验：stance 枚举、confidence 裁剪 0~1、未知代码丢弃、缺失补齐、覆盖率记录；
- 审计：每次调用记录 tokens/credits/耗时（不写密钥、不回显密钥）。

密钥池（不落日志、不回显）：环境变量 LLM_INFO_KEY / LLM_API_KEY → 主密钥 /workspace/.llm_info_key
→ 备用密钥 /workspace/.llm_info_key.backup（均 0600）。普通模型主→备自动切换；某把密钥失败
（401/403/429/超时等）自动换下一把重试，结果记录 key_role（角色名，不记录密钥值）。
高级复核（M-25，仅手动触发）：备用密钥下可见的高级模型 kimi-k3，仅对主研判里最关键的
≤3 只候选做二次复核（compact prompt + 当日高级预算 ADVANCED_BUDGET + 幂等缓存），
不参与主组/主模型/命中规律，独立落盘 data/ai_forecast/<YYYYMMDD>__kimi-k3.json。
CLI:
  python3 -m engine.ai_forecast --self-test
  python3 -m engine.ai_forecast --run [--date YYYY-MM-DD] [--model M] [--force]
  python3 -m engine.ai_forecast --advanced [--date YYYY-MM-DD] [--force]
  python3 -m engine.ai_forecast --show [--date YYYY-MM-DD]
"""
from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

from engine import atomic_io as aio

TZ8 = _dt.timezone(_dt.timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent.parent          # app-with-alpha
DATA_DIR = BASE_DIR / "data"
OUT_DIR = DATA_DIR / "ai_forecast"
LATEST = DATA_DIR / "ai_forecast.json"
CALL_LOG = OUT_DIR / "_calls.jsonl"
KEY_FILES = [
    Path("/workspace/.llm_info_key"),
    BASE_DIR.parent / ".llm_info_key",
    BASE_DIR / ".llm_info_key",
]
BACKUP_KEY_FILES = [
    Path("/workspace/.llm_info_key.backup"),
    BASE_DIR.parent / ".llm_info_key.backup",
    BASE_DIR / ".llm_info_key.backup",
]

ENDPOINT = "https://www.ygxnhzy.cn/v1/chat/completions"
FREE_MODEL = "DeepSeek-V4.1-Flash 小力孩AI"      # 网关内 0 积分模型（实测 billed_credits=0）
PAID_MODEL = "deepseek-v4.1-flash"                # 付费兜底（实测约 0.21 积分/次）
DEFAULT_MODEL = FREE_MODEL                        # 默认零成本；失败自动降级 FALLBACK_MODEL
FALLBACK_MODEL = PAID_MODEL
ADVANCED_MODEL = "kimi-k3"                       # 备用密钥可见的高级模型：仅手动复核关键候选（不自动调用）
ADVANCED_MAX_ITEMS = 3                            # 每次只复核最关键的 ≤3 只，控制成本
ADVANCED_MAX_TOKENS = 600
ADVANCED_TIMEOUT = 180
ADVANCED_BUDGET = float(os.environ.get("AI_FORECAST_ADV_BUDGET", "4"))   # 高级模型当日积分上限（实测 3 只约 3.1 积分/次 → 默认每日最多 1 次）
ADVANCED_EST_CREDITS = float(os.environ.get("AI_FORECAST_ADV_EST", "3.2"))  # 调用前预估，用于预算预检
STANCES = ("bullish", "neutral", "bearish")
STANCE_LABEL = {"bullish": "偏强", "neutral": "中性", "bearish": "偏弱"}
MAX_CANDIDATES = 24
MAX_TOKENS = 2200
TIMEOUT = 120
BUDGET_CREDITS = float(os.environ.get("AI_FORECAST_BUDGET", "5"))

GROUP_LABELS = {
    "top5_all": "05 全A五股",
    "top5_main": "05 五股主板",
    "pick945": "05 09:45 AI选股",
    "pick1315": "05 13:15 AI选股",
    "alpha": "06 连板持仓",
}

_AUTO_DONE: set = set()
_TICK: Dict[str, float] = {"t": 0.0}
_AUTO_LOCK = __import__("threading").Lock()

SYSTEM_PROMPT = (
    "你是一名严谨的 A 股短线量化研究助理。你只根据用户提供的结构化数据，对候选股票做「下一交易日」的强弱研判；"
    "严禁编造新闻、公告、政策或不存在的题材催化。\n"
    "输出要求：\n"
    "1) 只输出一个合法 JSON 对象，不要 markdown 代码块或解释文字；\n"
    "2) 顶层字段：market_view{sentiment,confidence,summary} 与 items[]；\n"
    "3) 每只候选一个 item：{code, stance, confidence, reasons[], risks[]}；"
    "stance 只能是 bullish(偏强) / neutral(中性) / bearish(偏弱)；confidence 为 0~1 数值；"
    "reasons 1~2 条、每条不超过 40 字，必须引用输入里出现的字段或客观结构；risks 0~1 条、不超过 40 字；\n"
    "4) 必须覆盖输入中的全部候选，code 原样返回，不得新增候选，不得遗漏；\n"
    "5) 这只是研究影子信号：不给具体买卖指令、不承诺收益、不写目标价。"
)


# ----------------------------------------------------------------- 时间 / 基础

def _now(now: Optional[_dt.datetime] = None) -> _dt.datetime:
    if now is None:
        return _dt.datetime.now(TZ8)
    if now.tzinfo is None:
        return now.replace(tzinfo=TZ8)
    return now.astimezone(TZ8)


def normalize_day(day: Any) -> str:
    """接受 20261224 / 2026-12-24 / 2026/12/24 → '2026-12-24'；非法返回 ''。"""
    s = str(day or "").strip()
    m = re.match(r"^(\d{4})[-/]?(\d{2})[-/]?(\d{2})$", s)
    if not m:
        return ""
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    try:
        return _dt.date(y, mo, d).isoformat()
    except Exception:
        return ""


def _next_session(day: str) -> str:
    """下一交易日（与页面/服务端共用同一份交易日历，含元旦等法定休市）。"""
    try:
        from engine.daily_cycle import is_trading_day
        d = _dt.date.fromisoformat(day)
    except Exception:
        return ""
    for _ in range(40):
        d += _dt.timedelta(days=1)
        if is_trading_day(d.isoformat()):
            return d.isoformat()
    return d.isoformat()


def _slug(model: str) -> str:
    s = re.sub(r"[^A-Za-z0-9._-]+", "-", str(model or "")).strip("-").lower()
    return (s or "model")[:48]


def _read_json(path: Path) -> Optional[Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _readj(path: Path) -> Optional[Dict[str, Any]]:
    d = _read_json(path)
    return d if isinstance(d, dict) else None


def load_keys() -> List[Dict[str, str]]:
    """返回可用密钥池 [{role, key}]：环境变量 → 主密钥文件 → 备用密钥文件（去重）。
    role 仅用于审计（primary / backup / env:LLM_INFO_KEY），绝不返回或记录密钥值。"""
    out: List[Dict[str, str]] = []
    seen = set()

    def _add(role: str, v: Any) -> None:
        v = str(v or "").strip()
        if v and v not in seen:
            seen.add(v)
            out.append({"role": role, "key": v})

    for env in ("LLM_INFO_KEY", "LLM_API_KEY"):
        _add("env:" + env, os.environ.get(env))
    for p in KEY_FILES:
        try:
            if p.exists():
                _add("primary", p.read_text(encoding="utf-8"))
        except Exception:
            continue
    for p in BACKUP_KEY_FILES:
        try:
            if p.exists():
                _add("backup", p.read_text(encoding="utf-8"))
        except Exception:
            continue
    return out


def load_key() -> str:
    """第一把可用密钥（兼容旧调用；返回值不落日志、不回显）。"""
    ks = load_keys()
    return ks[0]["key"] if ks else ""


# ----------------------------------------------------------------- 输入收集

def _data_day(now: Optional[_dt.datetime] = None) -> str:
    """默认数据日：取 alpha_signals.date（YYYYMMDD）→ 其次 hit_gene groups 的日期 → 今天。"""
    a = _readj(DATA_DIR / "alpha_signals.json") or {}
    d = normalize_day(a.get("date"))
    if d:
        return d
    hg = _readj(BASE_DIR / "snapshot" / "data" / "hit_gene_model.json") or {}
    for m in ("pick1315", "pick945", "top5_all"):
        g = (hg.get("groups") or {}).get(m) or {}
        d = normalize_day(g.get("source_date") or g.get("source_base_date"))
        if d:
            return d
    return _now(now).date().isoformat()


def latest_candidate_day() -> str:
    """最新有真实候选的数据日（按命中基因各组 source_date 取最大，避免旧日期覆盖最新副本）。"""
    hg = _readj(BASE_DIR / "snapshot" / "data" / "hit_gene_model.json") or {}
    days = set()
    for g in (hg.get("groups") or {}).values():
        if isinstance(g, dict) and (g.get("main") or []):
            d = normalize_day(g.get("source_date") or g.get("source_base_date"))
            if d:
                days.add(d)
    for d in sorted(days, reverse=True):
        if _collect(d).get("candidates"):
            return d
    return ""


def _collect(day: str) -> Dict[str, Any]:
    """收集当日候选（命中基因模型各组主组）+ 市场背景；只读，不造数据。"""
    cand: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []

    def add(code: Any, name: Any, group: str, **kw: Any) -> None:
        code = str(code or "").strip()
        if not code:
            return
        if code not in cand:
            c = {"code": code, "name": str(name or ""), "groups": []}
            for k in ("theme", "bucket", "prob_pct", "board_height", "turnover_pct",
                      "main_fund_wan", "price", "model_note"):
                c[k] = None
            cand[code] = c
            order.append(code)
        c = cand[code]
        if group and group not in c["groups"]:
            c["groups"].append(group)
        if name and not c["name"]:
            c["name"] = str(name)
        for k, v in kw.items():
            if v is not None and c.get(k) in (None, "", []):
                c[k] = v

    hg = _readj(BASE_DIR / "snapshot" / "data" / "hit_gene_model.json") or {}
    groups = hg.get("groups") or {}
    sources: Dict[str, Any] = {}
    for m, label in GROUP_LABELS.items():
        g = groups.get(m) or {}
        sd = normalize_day(g.get("source_date") or g.get("source_base_date"))
        if sd != day:
            continue
        rows = g.get("main") or []
        sources[m] = {"label": label, "n": len(rows), "date": sd}
        for card in rows:
            if not isinstance(card, dict):
                continue
            theme = card.get("board") if m == "alpha" else None
            add(
                card.get("code"), card.get("name"), label,
                theme=theme if theme and theme not in ("主板", "创业板", "科创板", "北交所") else None,
                bucket=card.get("bucket_label") if card.get("bucket_label") not in (None, "", "—") else None,
                prob_pct=card.get("prob_pct"),
            )

    # 06 连板持仓补充字段（连板数/换手/主力净额/价格）——仅当 alpha_signals 日期与数据日一致
    a = _readj(DATA_DIR / "alpha_signals.json") or {}
    a_date = normalize_day(a.get("date"))
    if a_date == day:
        for h in a.get("holds") or []:
            if not isinstance(h, dict):
                continue
            code = str(h.get("code") or "").strip()
            if code not in cand:
                continue
            add(
                code, h.get("name"), "06 连板持仓",
                theme=h.get("board") or None,
                bucket=h.get("bucket_name") or None,
                prob_pct=h.get("prob") or None,
                board_height=h.get("lbc"),
                turnover_pct=h.get("hs"),
                main_fund_wan=round(float(h.get("fund")) / 10000.0, 1) if isinstance(h.get("fund"), (int, float)) else None,
                price=h.get("price"),
                model_note=(str(h.get("reason") or "")[:60] or None),
            )

    cands = [cand[k] for k in order][:MAX_CANDIDATES]

    market: Dict[str, Any] = {"date": day, "cycle": None, "web_hot": None}
    if a_date == day and isinstance(a.get("cycle"), dict):
        cyc = a["cycle"]
        market["cycle"] = {
            "phase": cyc.get("phase"),
            "limitup_count": cyc.get("count"),
            "max_board": cyc.get("max_board"),
            "ge2_count": cyc.get("ge2"),
            "note": "zzshare 当日涨停池透明规则统计（涨停家数/最高连板/连板家数）",
        }
    wh = _readj(BASE_DIR / "snapshot" / "data" / "web_hot.json") or {}
    if normalize_day(wh.get("date")) == day:
        market["web_hot"] = [
            {"name": it.get("n"), "heat": it.get("heat"), "tier": it.get("tier")}
            for it in (wh.get("items") or [])[:6] if isinstance(it, dict)
        ]

    return {
        "date": day,
        "candidates": cands,
        "market": market,
        "sources": sources,
        "alpha_cycle_available": bool(market.get("cycle")),
    }


# ----------------------------------------------------------------- Prompt

def _build_prompt(day: str, candidates: List[Dict[str, Any]], market: Dict[str, Any]) -> tuple:
    payload = {
        "trade_date": day,
        "target_session": _next_session(day),
        "market": market,
        "candidates": [
            {k: v for k, v in c.items() if v not in (None, "", [])}
            for c in candidates
        ],
    }
    user = (
        "以下是平台当日候选与市场背景的结构化数据（JSON）：\n" +
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")) +
        "\n\n请严格按 system 要求输出 JSON：market_view + 覆盖全部候选的 items（code 原样、stance 三选一、confidence 0~1、reasons 1~2 条、risks 0~1 条）。"
    )
    stats = {"chars": len(user), "n_candidates": len(candidates), "n_fields": sum(len(c) for c in candidates)}
    return SYSTEM_PROMPT, user, stats


def _sig(text: str, model: str, day: str) -> str:
    h = hashlib.sha256()
    h.update(("%s|%s|" % (model, day)).encode("utf-8"))
    h.update(text.encode("utf-8"))
    return h.hexdigest()[:20]


def _parse_json(content: str) -> Optional[Dict[str, Any]]:
    s = str(content or "").strip()
    if not s:
        return None
    s = re.sub(r"^```(?:json)?\s*", "", s, flags=re.I)
    s = re.sub(r"\s*```$", "", s)
    i, j = s.find("{"), s.rfind("}")
    if i < 0 or j <= i:
        return None
    try:
        d = json.loads(s[i:j + 1])
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _clamp01(v: Any) -> Optional[float]:
    try:
        f = float(v)
    except Exception:
        return None
    if f != f:  # NaN
        return None
    return round(max(0.0, min(1.0, f)), 4)


def _str_list(v: Any, max_n: int, max_len: int = 80) -> List[str]:
    if isinstance(v, str):
        v = [v]
    if not isinstance(v, list):
        return []
    out = []
    for x in v:
        s = str(x).strip()
        if s:
            out.append(s[:max_len])
        if len(out) >= max_n:
            break
    return out


def _validate(parsed: Optional[Dict[str, Any]], candidates: List[Dict[str, Any]]) -> Dict[str, Any]:
    codes = {c["code"] for c in candidates}
    name_of = {c["code"]: c.get("name") or "" for c in candidates}
    raw_items = parsed.get("items") if isinstance(parsed, dict) else None
    by_code: Dict[str, Dict[str, Any]] = {}
    unknown: List[str] = []
    dup = 0
    for it in (raw_items if isinstance(raw_items, list) else []):
        if not isinstance(it, dict):
            continue
        code = str(it.get("code") or "").strip()
        if code not in codes:
            unknown.append(code)
            continue
        if code in by_code:
            dup += 1
            continue
        stance = str(it.get("stance") or "").strip().lower()
        if stance not in STANCES:
            stance = None
        by_code[code] = {
            "code": code,
            "name": name_of.get(code) or str(it.get("name") or ""),
            "stance": stance,
            "stance_label": STANCE_LABEL.get(stance or "", None),
            "confidence": _clamp01(it.get("confidence")),
            "reasons": _str_list(it.get("reasons"), 2, 80),
            "risks": _str_list(it.get("risks"), 1, 80),
        }

    items: List[Dict[str, Any]] = []
    missing: List[str] = []
    for c in candidates:
        it = by_code.get(c["code"])
        if it:
            items.append(it)
        else:
            missing.append(c["code"])
            items.append({
                "code": c["code"], "name": c.get("name") or "",
                "stance": None, "stance_label": None, "confidence": None,
                "reasons": [], "risks": [], "missing": True,
            })

    mv_raw = parsed.get("market_view") if isinstance(parsed, dict) else None
    mv: Dict[str, Any] = {"sentiment": None, "confidence": None, "summary": ""}
    if isinstance(mv_raw, dict):
        sent = str(mv_raw.get("sentiment") or "").strip()
        mv = {
            "sentiment": sent[:20] or None,
            "confidence": _clamp01(mv_raw.get("confidence")),
            "summary": str(mv_raw.get("summary") or "").strip()[:120],
        }

    valid = sum(1 for x in items if x.get("stance"))
    return {
        "items": items,
        "market_view": mv,
        "unknown_codes": unknown[:8],
        "duplicate_count": dup,
        "missing_count": len(missing),
        "missing_codes": missing[:8],
        "valid_count": valid,
        "coverage": round(valid / len(candidates), 4) if candidates else 0.0,
    }


# ----------------------------------------------------------------- 调用

def _call_llm(system: str, user: str, key: str, model: str,
              max_tokens: int = MAX_TOKENS, timeout: int = TIMEOUT) -> Dict[str, Any]:
    payload = {
        "model": model,
        "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
        "temperature": 0.2,
        "max_tokens": max_tokens,
        "response_format": {"type": "json_object"},
        "thinking": {"type": "disabled"},
        "stream": False,
    }
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = {
        "Authorization": "Bearer " + key,
        "Content-Type": "application/json",
        "User-Agent": "ai-forecast-shadow/1.0",
    }
    t0 = time.time()
    attempts = 0
    last_err = ""
    for attempt in (1, 2, 3):
        attempts = attempt
        try:
            req = urllib.request.Request(ENDPOINT, data=data, headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read().decode("utf-8", "replace")
            d = json.loads(raw)
            ch = (d.get("choices") or [{}])[0]
            msg = ch.get("message") or {}
            content = msg.get("content") or ""
            usage = d.get("usage") or {}
            xlh = usage.get("xlh") or {}
            billed = float(xlh.get("billed_credits") or 0.0)
            ct_details = usage.get("completion_tokens_details") or {}
            pt_details = usage.get("prompt_tokens_details") or {}
            return {
                "ok": True,
                "content": content,
                "billed": billed,
                "usage": {
                    "prompt_tokens": int(usage.get("prompt_tokens") or 0),
                    "completion_tokens": int(usage.get("completion_tokens") or 0),
                    "total_tokens": int(usage.get("total_tokens") or 0),
                    "reasoning_tokens": int(ct_details.get("reasoning_tokens") or 0),
                    "cached_tokens": int(pt_details.get("cached_tokens") or 0),
                },
                "sec": round(time.time() - t0, 2),
                "attempts": attempts,
                "error": "",
            }
        except urllib.error.HTTPError as e:
            code = e.code
            try:
                body = e.read().decode("utf-8", "replace")[:300]
            except Exception:
                body = ""
            last_err = "HTTP %s: %s" % (code, body)
            if code in (400, 401, 403, 404, 422):
                break
            if attempt < 3:
                time.sleep(2 if attempt == 1 else 5)
        except Exception as e:  # 超时 / 连接失败
            last_err = "%s: %s" % (type(e).__name__, str(e)[:200])
            if attempt < 3:
                time.sleep(2 if attempt == 1 else 5)
    return {
        "ok": False, "content": "", "billed": 0.0,
        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                  "reasoning_tokens": 0, "cached_tokens": 0},
        "sec": round(time.time() - t0, 2), "attempts": attempts, "error": last_err,
    }


def _keys_for_model(model: str, keys: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """高级模型只在备用密钥可见 → 高级模型按 备用→环境变量→主 排序；普通模型保持 主→备。"""
    if model == ADVANCED_MODEL:
        order = {"backup": 0, "env:LLM_INFO_KEY": 1, "env:LLM_API_KEY": 1, "primary": 2}
        return sorted(keys, key=lambda e: order.get(e.get("role", ""), 3))
    return keys


def _invoke(system: str, user: str, model: str, keys: List[Dict[str, str]],
            max_tokens: int = MAX_TOKENS, timeout: int = TIMEOUT) -> tuple:
    """按密钥池顺序调用模型（可自动主→备切换）；非 JSON 时同密钥补调一次；
    返回 (resp, parsed)，resp["key_role"] 记录实际生效角色（不记录密钥值）。"""
    resp: Dict[str, Any] = {}
    parsed: Any = None
    for idx, ent in enumerate(_keys_for_model(model, keys)):
        r = _call_llm(system, user, ent["key"], model, max_tokens=max_tokens, timeout=timeout)
        p = _parse_json(r.get("content")) if r.get("ok") else None
        if r.get("ok") and p is None:
            r2 = _call_llm(system, user, ent["key"], model, max_tokens=max_tokens, timeout=timeout)
            if r2.get("ok"):
                r["billed"] = float(r.get("billed") or 0) + float(r2.get("billed") or 0)
                r["sec"] = round(float(r.get("sec") or 0) + float(r2.get("sec") or 0), 2)
                r["usage"] = {k: int((r.get("usage") or {}).get(k) or 0) + int((r2.get("usage") or {}).get(k) or 0)
                              for k in ("prompt_tokens", "completion_tokens", "total_tokens",
                                        "reasoning_tokens", "cached_tokens")}
                r["content"] = r2.get("content", "")
                r["attempts"] = int(r.get("attempts") or 0) + int(r2.get("attempts") or 0)
                r["error"] = r2.get("error") or ""
                p = _parse_json(r.get("content"))
        r["key_role"] = ent.get("role", "")
        r["key_tries"] = idx + 1
        resp, parsed = r, p
        if r.get("ok") and p is not None:
            break
    return resp, parsed


def _audit(entry: Dict[str, Any]) -> None:
    try:
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        with open(CALL_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _today_spent(now: Optional[_dt.datetime] = None) -> float:
    day = _now(now).date().isoformat()
    total = 0.0
    try:
        if CALL_LOG.exists():
            with open(CALL_LOG, "r", encoding="utf-8") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                    except Exception:
                        continue
                    if str(e.get("ts") or "")[:10] == day:
                        total += float(e.get("billed") or 0.0)
    except Exception:
        pass
    return round(total, 6)


def _today_calls(now: Optional[_dt.datetime] = None) -> int:
    day = _now(now).date().isoformat()
    n = 0
    try:
        if CALL_LOG.exists():
            with open(CALL_LOG, "r", encoding="utf-8") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                    except Exception:
                        continue
                    if str(e.get("ts") or "")[:10] == day:
                        n += 1
    except Exception:
        pass
    return n


# ----------------------------------------------------------------- 主流程

def _out_path(day: str, model: str) -> Path:
    stem = day.replace("-", "")
    if model != DEFAULT_MODEL:
        return OUT_DIR / ("%s__%s.json" % (stem, _slug(model)))
    return OUT_DIR / ("%s.json" % stem)


def run(day: Optional[str] = None, model: Optional[str] = None, force: bool = False,
        now: Optional[_dt.datetime] = None) -> Dict[str, Any]:
    """生成（或复用）指定数据日的 AI 研判影子结果。"""
    d = normalize_day(day) or latest_candidate_day() or _data_day(now)
    if not d:
        return {"ok": False, "error": "bad_date"}
    model = (model or DEFAULT_MODEL).strip()
    ci = _collect(d)
    cands = ci.get("candidates") or []
    if not cands:
        return {"ok": False, "error": "no_candidates", "date": d,
                "hint": "当日暂无已生成的候选（等待 05/06 选股或 hit_gene 模型）"}

    system, user, pstats = _build_prompt(d, cands, ci.get("market") or {})
    sig = _sig(system + "\n" + user, model, d)
    out_path = _out_path(d, model)

    if not force and out_path.exists():
        old = _readj(out_path)
        if old and old.get("input_sig") == sig and old.get("items"):
            old = dict(old)
            old["ok"] = True
            old["cache"] = {"hit": True, "input_sig": sig}
            old["cost"] = dict(old.get("cost") or {})
            old["cost"]["billed_credits"] = 0.0
            old["cost"]["sec"] = 0.0
            return old

    keys = load_keys()
    if not keys:
        return {"ok": False, "error": "no_api_key", "date": d,
                "hint": "写入 /workspace/.llm_info_key（0600）或设置 LLM_INFO_KEY 环境变量"}

    spent = _today_spent(now)
    if spent >= BUDGET_CREDITS:
        return {"ok": False, "error": "budget_exceeded", "date": d,
                "spent_today": spent, "budget": BUDGET_CREDITS}

    planned_model = model

    def _audit_call(m: str, r: dict, p: Any) -> None:
        _audit({
            "ts": _now(now).isoformat(timespec="seconds"),
            "date": d, "model": m, "ok": bool(r.get("ok") and p is not None),
            "billed": float(r.get("billed") or 0.0),
            "usage": r.get("usage") or {},
            "sec": r.get("sec"), "attempts": r.get("attempts"),
            "key_role": r.get("key_role") or "",
            "error": ("" if p is not None else (r.get("error") or "parse_failed"))[:200],
        })

    resp, parsed = _invoke(system, user, model, keys)
    used_model, fallback_from = model, None
    _audit_call(model, resp, parsed)
    if (not resp.get("ok") or parsed is None) and model == DEFAULT_MODEL and FALLBACK_MODEL != model:
        # 免费主模型失败（限流/超时/非 JSON）→ 自动降级付费兜底模型，结果里标注 fallback
        rb, pb = _invoke(system, user, FALLBACK_MODEL, keys)
        _audit_call(FALLBACK_MODEL, rb, pb)
        if rb.get("ok") and pb is not None:
            fallback_from, used_model = model, FALLBACK_MODEL
            resp, parsed = rb, pb
    if not resp.get("ok"):
        return {"ok": False, "error": "llm_call_failed",
                "detail": (resp.get("error") or "unknown")[:200], "date": d, "model": model}
    if parsed is None:
        return {"ok": False, "error": "parse_failed", "date": d, "model": model}
    val = _validate(parsed, cands)
    if val["valid_count"] == 0:
        return {"ok": False, "error": "invalid_output", "detail": "模型未返回任何可校验的候选研判",
                "date": d, "model": model, "unknown_codes": val["unknown_codes"]}

    doc = {
        "schema": "ai_forecast/v1",
        "ok": True,
        "date": d,
        "target_date": _next_session(d),
        "generated_at": _now(now).isoformat(timespec="seconds"),
        "model": used_model,
        "model_planned": planned_model,
        "key_role": resp.get("key_role") or "",
        "fallback": ({"from": fallback_from, "to": used_model} if fallback_from else None),
        "shadow": True,
        "mode": "shadow",
        "note": "AI 研判为影子层：不参与主组/主模型/命中规律，不构成任何证券投资建议；仅基于输入结构化数据的短线强弱研判。",
        "market": ci.get("market") or {},
        "candidates": [
            {k: c.get(k) for k in ("code", "name", "groups", "theme", "bucket", "prob_pct",
                                   "board_height", "turnover_pct", "main_fund_wan") if c.get(k) not in (None, [], "")}
            for c in cands
        ],
        "market_view": val["market_view"],
        "items": val["items"],
        "quality": {
            "valid_count": val["valid_count"],
            "coverage": val["coverage"],
            "missing_count": val["missing_count"],
            "missing_codes": val["missing_codes"],
            "unknown_codes": val["unknown_codes"],
            "duplicate_count": val["duplicate_count"],
        },
        "cost": {
            "billed_credits": round(float(resp.get("billed") or 0.0), 6),
            "prompt_tokens": (resp.get("usage") or {}).get("prompt_tokens"),
            "completion_tokens": (resp.get("usage") or {}).get("completion_tokens"),
            "total_tokens": (resp.get("usage") or {}).get("total_tokens"),
            "reasoning_tokens": (resp.get("usage") or {}).get("reasoning_tokens"),
            "cached_tokens": (resp.get("usage") or {}).get("cached_tokens"),
            "sec": resp.get("sec"),
            "attempts": resp.get("attempts"),
            "budget_credits": BUDGET_CREDITS,
            "spent_today": round(spent + float(resp.get("billed") or 0.0), 6),
        },
        "cache": {"hit": False, "input_sig": sig},
        "input_sig": sig,
        "prompt_stats": pstats,
        "source": "local_llm_shadow",
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    aio.atomic_write_json(str(out_path), doc, indent=2)
    if model == DEFAULT_MODEL:
        _prev = _readj(LATEST) or {}
        _prev_d = normalize_day(_prev.get("date"))
        if not _prev_d or d >= _prev_d:
            aio.atomic_write_json(str(LATEST), doc, indent=2)
    return doc


# ----------------------------------------------------------------- 高级复核（备用密钥 · kimi-k3，仅手动触发）

def _adv_path(day: str) -> Path:
    return OUT_DIR / ("%s__%s.json" % (day.replace("-", ""), _slug(ADVANCED_MODEL)))


def _model_spent_today(model: str, now: Optional[_dt.datetime] = None) -> float:
    day = _now(now).date().isoformat()
    total = 0.0
    try:
        if CALL_LOG.exists():
            with open(CALL_LOG, "r", encoding="utf-8") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                    except Exception:
                        continue
                    if str(e.get("ts") or "")[:10] == day and e.get("model") == model:
                        total += float(e.get("billed") or 0.0)
    except Exception:
        pass
    return round(total, 6)


def _pick_key_items(doc: Dict[str, Any], limit: int = ADVANCED_MAX_ITEMS) -> List[Dict[str, Any]]:
    """从主研判挑最值得复核的关键候选：偏强优先 → 置信度高优先 → 模型概率高优先。"""
    rank = {"bullish": 0, "neutral": 1, "bearish": 2}
    cand = {c.get("code"): c for c in (doc.get("candidates") or []) if c.get("code")}
    items = [x for x in (doc.get("items") or []) if x.get("code") and x.get("stance")]
    def _k(x):
        g = cand.get(x.get("code")) or {}
        return (rank.get(x.get("stance"), 3), -float(x.get("confidence") or 0),
                -float(g.get("prob_pct") or 0))
    items.sort(key=_k)
    return items[:max(1, limit)]


def _build_advanced_prompt(day: str, shortlist: List[Dict[str, Any]], doc: Dict[str, Any]) -> tuple:
    cand = {c.get("code"): c for c in (doc.get("candidates") or []) if c.get("code")}
    rows = []
    for x in shortlist:
        g = cand.get(x.get("code")) or {}
        rows.append({
            "code": x.get("code"), "name": x.get("name") or g.get("name") or "",
            "groups": g.get("groups") or [], "main_stance": x.get("stance"),
            "main_confidence": x.get("confidence"),
            "main_reasons": x.get("reasons") or [], "main_risks": x.get("risks") or [],
            "prob_pct": g.get("prob_pct"), "bucket": g.get("bucket"),
            "board_height": g.get("board_height"), "main_fund_wan": g.get("main_fund_wan"),
        })
    ctx = {"date": day, "target_date": doc.get("target_date") or _next_session(day),
           "market_view": doc.get("market_view") or {}, "shortlist": rows,
           "index_cycle": (doc.get("market") or {}).get("cycle") or {}}
    system = (
        "你是 A 股短线资深复核员。平台已有主模型对下列重点候选给出初步研判，你的任务是做独立二次复核："
        "只依据输入里的结构化字段判断主模型是否高估/低估，不要复述全部理由，严禁编造新闻、公告或题材催化。\n"
        "输出要求：\n"
        "1) 只输出一个合法 JSON 对象，不要 markdown 或解释；\n"
        "2) 顶层：market_check{agree(bool), note(≤40字)} 与 reviews[]；\n"
        "3) 每只候选一条：{code, verdict, confidence, key_point, risk}；"
        "verdict 只能是 confirm(维持) / downgrade(下调) / upgrade(上调)，confidence 为 0~1，"
        "key_point 与 risk 各 ≤36 字且必须引用输入字段；\n"
        "4) 必须覆盖 shortlist 全部 code，不得新增候选；不给买卖指令或目标价。"
    )
    user = "请复核以下结构化输入并只输出 JSON：\n" + json.dumps(ctx, ensure_ascii=False, separators=(",", ":"))
    stats = {"n_candidates": len(rows), "prompt_chars": len(user)}
    return system, user, stats


def _validate_advanced(parsed: Optional[Dict[str, Any]], shortlist: List[Dict[str, Any]]) -> Dict[str, Any]:
    src = {x.get("code"): x for x in shortlist if x.get("code")}
    codes = list(src.keys())
    raw_items = None
    if isinstance(parsed, dict):
        raw_items = parsed.get("items") if parsed.get("items") is not None else parsed.get("reviews")
    out_items: List[Dict[str, Any]] = []
    seen = set(); unknown: List[str] = []; dup = 0
    for r in (raw_items or []):
        if not isinstance(r, dict):
            continue
        code = str(r.get("code") or "").strip()
        if not code:
            continue
        if code not in src:
            unknown.append(code); continue
        if code in seen:
            dup += 1; continue
        v = str(r.get("verdict") or "").strip().lower()
        if v.startswith("confirm") or v in ("keep", "维持"):
            v = "confirm"
        elif v.startswith("downgrade") or v in ("down", "下调"):
            v = "downgrade"
        elif v.startswith("upgrade") or v in ("up", "上调"):
            v = "upgrade"
        else:
            v = ""
        b = src[code]
        out_items.append({
            "code": code, "name": b.get("name") or "",
            "main_stance": b.get("stance"), "main_stance_label": b.get("stance_label"),
            "main_confidence": b.get("confidence"),
            "verdict": v or None,
            "verdict_label": {"confirm": "维持", "downgrade": "下调", "upgrade": "上调"}.get(v, "未评"),
            "confidence": _clamp01(r.get("confidence")),
            "key_point": (_str_list([r.get("key_point")], 1, 48) or [""])[0],
            "risk": (_str_list([r.get("risk")], 1, 48) or [""])[0],
            "missing": False,
        })
        seen.add(code)
    missing = [c for c in codes if c not in seen]
    for c in missing:
        b = src[c]
        out_items.append({
            "code": c, "name": b.get("name") or "",
            "main_stance": b.get("stance"), "main_stance_label": b.get("stance_label"),
            "main_confidence": b.get("confidence"),
            "verdict": None, "verdict_label": "未评", "confidence": None,
            "key_point": "", "risk": "", "missing": True,
        })
    valid = sum(1 for x in out_items if not x.get("missing") and x.get("verdict"))
    return {
        "market_check": _validate_market_check(parsed),
        "items": out_items, "valid_count": valid, "missing_count": len(missing),
        "missing_codes": missing, "unknown_codes": unknown, "duplicate_count": dup,
        "coverage": round(valid / len(codes), 4) if codes else 0.0,
    }


def _validate_market_check(parsed: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    mc = parsed.get("market_check") if isinstance(parsed, dict) else None
    out: Dict[str, Any] = {"agree": None, "note": ""}
    if isinstance(mc, dict):
        if mc.get("agree") is not None:
            out["agree"] = bool(mc.get("agree"))
        if mc.get("note"):
            out["note"] = (_str_list([mc.get("note")], 1, 60) or [""])[0]
    return out


def run_advanced(day: Optional[str] = None, force: bool = False,
                 now: Optional[_dt.datetime] = None) -> Dict[str, Any]:
    """高级复核（仅手动触发）：用备用密钥下的 kimi-k3 对主研判里最关键的 ≤3 只候选做二次复核。"""
    d = normalize_day(day) or latest_candidate_day() or _data_day(now)
    if not d:
        return {"ok": False, "error": "bad_date"}
    base = load(d) or {}
    if not base or not base.get("items"):
        return {"ok": False, "error": "no_base_forecast", "date": d,
                "hint": "先生成当日 AI 研判（/api/ext/ai-forecast?refresh=1）"}
    shortlist = _pick_key_items(base)
    if not shortlist:
        return {"ok": False, "error": "no_shortlist", "date": d}
    system, user, stats = _build_advanced_prompt(d, shortlist, base)
    sig = _sig(system + "\n" + user + "\n" + str(base.get("input_sig") or ""), ADVANCED_MODEL, d)
    path = _adv_path(d)
    if not force and path.exists():
        old = _readj(path)
        if old and old.get("items"):
            _old_codes = [x.get("code") for x in (old.get("items") or [])]
            _sl_codes = [x.get("code") for x in shortlist]
            _exact = (old.get("input_sig") == sig)
            # 精确命中，或主研判基于同一数据日重算（base_input_sig 相同且重点候选相同）→ 复用，避免重复计费
            _same_basis = bool(old.get("base_input_sig")) and old.get("base_input_sig") == base.get("input_sig") \
                and _old_codes == _sl_codes
            if _exact or _same_basis:
                old = dict(old)
                old["ok"] = True
                old["cache"] = {"hit": True, "input_sig": sig,
                                "basis": ("exact" if _exact else "base_input_sig+codes")}
                old["cost"] = dict(old.get("cost") or {})
                old["cost"]["billed_credits"] = 0.0
                old["cost"]["sec"] = 0.0
                return old
    keys = load_keys()
    if not keys:
        return {"ok": False, "error": "no_api_key", "date": d}
    spent = _today_spent(now)
    if spent >= BUDGET_CREDITS:
        return {"ok": False, "error": "budget_exceeded", "date": d,
                "spent_today": spent, "budget": BUDGET_CREDITS}
    spent_adv = _model_spent_today(ADVANCED_MODEL, now)
    if spent_adv + ADVANCED_EST_CREDITS > ADVANCED_BUDGET:
        return {"ok": False, "error": "adv_budget_exceeded", "date": d,
                "spent_adv_today": round(spent_adv, 6), "adv_budget": ADVANCED_BUDGET,
                "est_credits": ADVANCED_EST_CREDITS,
                "hint": "高级模型当日预算已用尽（实测约 3.1 积分/次，默认每日 1 次；次日或调高 AI_FORECAST_ADV_BUDGET 后再试）"}
    if spent + ADVANCED_EST_CREDITS > BUDGET_CREDITS:
        return {"ok": False, "error": "budget_exceeded", "date": d,
                "spent_today": spent, "budget": BUDGET_CREDITS,
                "est_credits": ADVANCED_EST_CREDITS,
                "hint": "当日总预算不足以覆盖高级复核预估费用（约 3.2 积分）"}
    resp, parsed = _invoke(system, user, ADVANCED_MODEL, keys,
                           max_tokens=ADVANCED_MAX_TOKENS, timeout=ADVANCED_TIMEOUT)
    p_ok = parsed if isinstance(parsed, dict) else None
    _audit({
        "ts": _now(now).isoformat(timespec="seconds"), "date": d, "model": ADVANCED_MODEL,
        "tier": "advanced", "ok": bool(resp.get("ok") and p_ok is not None),
        "billed": float(resp.get("billed") or 0.0), "usage": resp.get("usage") or {},
        "sec": resp.get("sec"), "attempts": resp.get("attempts"),
        "key_role": resp.get("key_role") or "",
        "error": ("" if p_ok is not None else (resp.get("error") or "parse_failed"))[:200],
    })
    if not resp.get("ok"):
        return {"ok": False, "error": "llm_call_failed",
                "detail": (resp.get("error") or "unknown")[:200], "date": d, "model": ADVANCED_MODEL}
    if p_ok is None:
        return {"ok": False, "error": "parse_failed", "date": d, "model": ADVANCED_MODEL}
    val = _validate_advanced(p_ok, shortlist)
    if val["valid_count"] == 0:
        return {"ok": False, "error": "invalid_output", "date": d, "model": ADVANCED_MODEL,
                "unknown_codes": val["unknown_codes"]}
    billed = round(float(resp.get("billed") or 0.0), 6)
    doc = {
        "schema": "ai_forecast_advanced/v1",
        "ok": True,
        "date": d,
        "target_date": base.get("target_date") or _next_session(d),
        "generated_at": _now(now).isoformat(timespec="seconds"),
        "model": ADVANCED_MODEL,
        "tier": "advanced",
        "key_role": resp.get("key_role") or "",
        "base_model": base.get("model"),
        "base_generated_at": base.get("generated_at"),
        "base_input_sig": base.get("input_sig"),
        "shadow": True,
        "note": "高级复核为影子层二次意见（备用密钥 · 高级模型 · 仅手动触发）：不参与主组/主模型/命中规律，不构成投资建议。",
        "market_check": val["market_check"],
        "items": val["items"],
        "quality": {
            "valid_count": val["valid_count"], "coverage": val["coverage"],
            "missing_count": val["missing_count"], "missing_codes": val["missing_codes"],
            "unknown_codes": val["unknown_codes"], "duplicate_count": val["duplicate_count"],
        },
        "cost": {
            "billed_credits": billed,
            "prompt_tokens": (resp.get("usage") or {}).get("prompt_tokens"),
            "completion_tokens": (resp.get("usage") or {}).get("completion_tokens"),
            "total_tokens": (resp.get("usage") or {}).get("total_tokens"),
            "reasoning_tokens": (resp.get("usage") or {}).get("reasoning_tokens"),
            "cached_tokens": (resp.get("usage") or {}).get("cached_tokens"),
            "sec": resp.get("sec"), "attempts": resp.get("attempts"),
            "budget_credits": BUDGET_CREDITS, "adv_budget_credits": ADVANCED_BUDGET,
            "adv_spent_today": round(spent_adv + billed, 6),
            "spent_today": round(spent + billed, 6),
        },
        "cache": {"hit": False, "input_sig": sig},
        "input_sig": sig,
        "prompt_stats": stats,
        "source": "local_llm_advanced_shadow",
    }
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    aio.atomic_write_json(str(path), doc, indent=2)
    return doc


def load_advanced(day: Optional[str] = None) -> Optional[Dict[str, Any]]:
    d = normalize_day(day) if day is not None else (latest_candidate_day() or _data_day())
    if not d:
        return None
    return _readj(_adv_path(d))


def load(day: Optional[str] = None, model: Optional[str] = None) -> Optional[Dict[str, Any]]:
    if day is None:
        return _readj(LATEST)
    d = normalize_day(day)
    if not d:
        return None
    return _readj(_out_path(d, model or DEFAULT_MODEL))


def overview() -> Dict[str, Any]:
    doc = load() or {}
    if not doc:
        return {
            "available": False,
            "note": "尚未生成 AI 研判：盘后自动运行（交易日 15:05 后一次）或 GET /api/ext/ai-forecast?refresh=1",
            "shadow": True,
        }
    items = doc.get("items") or []
    cnt = {"total": len(items),
           "bullish": sum(1 for x in items if x.get("stance") == "bullish"),
           "neutral": sum(1 for x in items if x.get("stance") == "neutral"),
           "bearish": sum(1 for x in items if x.get("stance") == "bearish"),
           "missing": sum(1 for x in items if not x.get("stance"))}
    return {
        "available": True,
        "schema": doc.get("schema"),
        "date": doc.get("date"),
        "target_date": doc.get("target_date"),
        "generated_at": doc.get("generated_at"),
        "model": doc.get("model"),
        "shadow": True,
        "market_view": doc.get("market_view"),
        "counts": cnt,
        "quality": doc.get("quality"),
        "cost": doc.get("cost"),
        "cache": doc.get("cache"),
        "spent_today_credits": _today_spent(),
        "calls_today": _today_calls(),
        "budget_credits": BUDGET_CREDITS,
        "advanced": _advanced_overview(doc),
        "note": doc.get("note"),
    }


def _advanced_overview(base_doc: Dict[str, Any]) -> Dict[str, Any]:
    adv = load_advanced(base_doc.get("date"))
    if not adv:
        return {"available": False, "model": ADVANCED_MODEL, "key_role": "backup",
                "adv_budget_credits": ADVANCED_BUDGET, "spent_adv_today": _model_spent_today(ADVANCED_MODEL),
                "hint": "仅手动触发：GET /api/ext/ai-forecast/advanced?refresh=1"}
    return {
        "available": True, "model": adv.get("model"), "key_role": adv.get("key_role") or "",
        "generated_at": adv.get("generated_at"), "count": len(adv.get("items") or []),
        "billed_credits": (adv.get("cost") or {}).get("billed_credits"),
        "adv_budget_credits": ADVANCED_BUDGET, "spent_adv_today": _model_spent_today(ADVANCED_MODEL),
        "market_check": adv.get("market_check"),
    }


def tick(now: Optional[_dt.datetime] = None) -> Optional[Dict[str, Any]]:
    """后台守护：候选就绪即自动执行预测并回填最新副本；失败不永久锁死，冷却后自动重试。"""
    import threading
    if os.environ.get("AI_FORECAST_AUTO", "1").strip().lower() in ("0", "false", "no"):
        return None
    n = _now(now)
    d = latest_candidate_day() or _data_day(n) or n.date().isoformat()
    if d in _AUTO_DONE:
        return None
    _tk = _TICK.get("t") or 0.0
    if time.time() - _tk < 300:      # 冷却 5 分钟：密钥后写也能自动补跑，不刷屏计费
        return None
    _TICK["t"] = time.time()
    try:
        with _AUTO_LOCK:
            if d in _AUTO_DONE:
                return None
            doc = load(d)
            if doc and doc.get("ok") and doc.get("items"):
                ci = _collect(d)
                cands = ci.get("candidates") or []
                if cands:
                    system, user, _ = _build_prompt(d, cands, ci.get("market") or {})
                    sig = _sig(system + "\n" + user, DEFAULT_MODEL, d)
                    if doc.get("input_sig") == sig:
                        _AUTO_DONE.add(d)
                        return None
            res = run(day=d, force=False, now=n)
            if isinstance(res, dict) and res.get("ok"):
                _AUTO_DONE.add(d)
            return res
    except Exception as e:  # 永不拖垮后台线程
        try:
            print("ai_forecast tick warn:", type(e).__name__, str(e)[:160], flush=True)
        except Exception:
            pass
        return None


# ----------------------------------------------------------------- 自检

def self_test() -> None:
    # 1) 日期与工具
    assert normalize_day("20261224") == "2026-12-24"
    assert normalize_day("2026/12/24") == "2026-12-24"
    assert normalize_day("bad") == ""
    assert _next_session("2026-12-24") == "2026-12-25"
    assert _parse_json('```json\n{"a":1}\n```') == {"a": 1}
    assert _parse_json("not json") is None
    assert _clamp01(1.7) == 1.0 and _clamp01(-0.2) == 0.0 and _clamp01("x") is None

    # 2) 校验边界：非法 stance、未知代码、缺失、裁剪
    cands = [{"code": "000001", "name": "甲"}, {"code": "000002", "name": "乙"}, {"code": "000003", "name": "丙"}]
    parsed = {
        "market_view": {"sentiment": "偏强", "confidence": 1.3, "summary": "测试"},
        "items": [
            {"code": "000001", "stance": "BULLISH", "confidence": 0.66, "reasons": ["r1", "r2", "r3"], "risks": ["k"]},
            {"code": "999999", "stance": "bullish", "confidence": 0.5},
            {"code": "000002", "stance": "up", "confidence": "x"},
        ],
    }
    v = _validate(parsed, cands)
    assert v["valid_count"] == 1 and v["missing_count"] == 1 and v["coverage"] == round(1 / 3, 4)
    assert v["items"][0]["stance"] == "bullish" and v["items"][0]["stance_label"] == "偏强"
    assert len(v["items"][0]["reasons"]) == 2
    assert v["unknown_codes"] == ["999999"]
    assert v["items"][1]["stance"] is None and v["items"][2]["missing"] is True
    assert v["market_view"]["confidence"] == 1.0

    # 3) 真实数据收集（只读，不发请求）
    d = _data_day()
    ci = _collect(d)
    assert ci["candidates"], "no candidates collected for %s" % d
    codes = [c["code"] for c in ci["candidates"]]
    assert len(codes) == len(set(codes))
    sys_p, usr_p, st = _build_prompt(d, ci["candidates"], ci["market"])
    assert st["n_candidates"] == len(codes) and "candidates" in usr_p

    # 4) 端到端（临时目录 + 假模型响应）：写盘、幂等、缓存命中
    import tempfile, shutil
    _m = sys.modules[__name__]          # 以 python -m 运行时本体是 __main__，必须 patch 当前模块自身
    tmp = Path(tempfile.mkdtemp(prefix="ai_forecast_test_"))
    g_out, g_latest, g_log, g_call = _m.OUT_DIR, _m.LATEST, _m.CALL_LOG, _m._call_llm
    g_keys = _m.load_keys
    _m.load_keys = lambda: [{"role": "primary", "key": "test-primary"},
                            {"role": "backup", "key": "test-backup"}]
    calls = {"n": 0}
    fake_items = [{"code": c["code"], "stance": "neutral", "confidence": 0.5,
                   "reasons": ["依据量价结构"], "risks": ["测试风险"]} for c in ci["candidates"]]
    fake_content = json.dumps({"market_view": {"sentiment": "中性", "confidence": 0.5, "summary": "自检"},
                               "items": fake_items}, ensure_ascii=False)

    def fake_call(system, user, key, model, max_tokens=MAX_TOKENS, timeout=TIMEOUT):
        calls["n"] += 1
        return {"ok": True, "content": fake_content, "billed": 0.01,
                "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150,
                          "reasoning_tokens": 0, "cached_tokens": 0},
                "sec": 0.01, "attempts": 1, "error": ""}

    try:
        _m.OUT_DIR = tmp
        _m.LATEST = tmp / "latest.json"
        _m.CALL_LOG = tmp / "_calls.jsonl"
        _m._call_llm = fake_call
        doc1 = run(day=d, force=True)
        assert doc1.get("ok") and doc1["quality"]["coverage"] == 1.0, doc1.get("error")
        assert calls["n"] == 1 and doc1.get("key_role") == "primary"
        doc2 = run(day=d, force=False)
        assert doc2.get("ok") and doc2["cost"]["billed_credits"] == 0.0 and calls["n"] == 1
        assert doc2["cache"]["hit"] is True
        doc3 = run(day=d, model=PAID_MODEL, force=False)
        assert doc3.get("ok") and calls["n"] == 2 and doc3["cost"]["billed_credits"] == 0.01
        assert doc3["model"] == PAID_MODEL
        assert load(d)["input_sig"] == doc1["input_sig"]
        assert overview()["available"] is True
        # 免费主模型失败 → 自动降级付费兜底
        def fake_call_fail_free(system, user, key, model, max_tokens=MAX_TOKENS, timeout=TIMEOUT):
            calls["n"] += 1
            if model == FREE_MODEL:
                return {"ok": False, "content": "", "billed": 0.0,
                        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                                  "reasoning_tokens": 0, "cached_tokens": 0},
                        "sec": 0.01, "attempts": 1, "error": "HTTP 429: rate limit"}
            return {"ok": True, "content": fake_content, "billed": 0.01,
                    "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150,
                              "reasoning_tokens": 0, "cached_tokens": 0},
                    "sec": 0.01, "attempts": 1, "error": ""}
        _m._call_llm = fake_call_fail_free
        calls["n"] = 0
        doc4 = run(day=d, force=True)
        # 免费模型在主/备两把密钥上都失败（2 次）→ 降级付费模型主密钥成功（1 次）
        assert doc4.get("ok") and doc4["model"] == PAID_MODEL and calls["n"] == 3
        assert doc4["fallback"] == {"from": FREE_MODEL, "to": PAID_MODEL} and doc4["key_role"] == "primary"

        # 密钥池：主密钥 401/403 → 自动切换备用密钥成功，结果只记录 key_role
        def fake_call_key_fail(system, user, key, model, max_tokens=MAX_TOKENS, timeout=TIMEOUT):
            calls["n"] += 1
            if key == "test-primary":
                return {"ok": False, "content": "", "billed": 0.0,
                        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                                  "reasoning_tokens": 0, "cached_tokens": 0},
                        "sec": 0.01, "attempts": 1, "error": "HTTP 401: unauthorized"}
            return {"ok": True, "content": fake_content, "billed": 0.01,
                    "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150,
                              "reasoning_tokens": 0, "cached_tokens": 0},
                    "sec": 0.01, "attempts": 1, "error": ""}
        _m._call_llm = fake_call_key_fail
        calls["n"] = 0
        doc5 = run(day=d, force=True)
        assert doc5.get("ok") and calls["n"] == 2 and doc5.get("key_role") == "backup", doc5.get("key_role")
        assert "test-primary" not in json.dumps(doc5) and "test-backup" not in json.dumps(doc5)

        # 高级复核：kimi-k3 只在备用密钥可见 → 优先备用密钥；仅复核 ≤3 只；同日缓存；费用审计
        sl = _pick_key_items(load(d))
        sl_codes = [x["code"] for x in sl]
        assert 1 <= len(sl_codes) <= ADVANCED_MAX_ITEMS
        adv_content = json.dumps({
            "market_check": {"agree": True, "note": "结构偏强，维持"},
            "reviews": [{"code": c, "verdict": ("confirm" if i == 0 else "downgrade"),
                         "confidence": 0.6, "key_point": "依据模型概率与量价结构",
                         "risk": "高位波动"} for i, c in enumerate(sl_codes)],
        }, ensure_ascii=False)
        adv_calls = {"n": 0, "pairs": []}

        def fake_call_adv(system, user, key, model, max_tokens=MAX_TOKENS, timeout=TIMEOUT):
            adv_calls["n"] += 1
            adv_calls["pairs"].append((model, key))
            if model != ADVANCED_MODEL or key != "test-backup":
                return {"ok": False, "content": "", "billed": 0.0,
                        "usage": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0,
                                  "reasoning_tokens": 0, "cached_tokens": 0},
                        "sec": 0.01, "attempts": 1, "error": "HTTP 404: model not found"}
            return {"ok": True, "content": adv_content, "billed": 0.2,
                    "usage": {"prompt_tokens": 200, "completion_tokens": 80, "total_tokens": 280,
                              "reasoning_tokens": 0, "cached_tokens": 0},
                    "sec": 0.5, "attempts": 1, "error": ""}
        _m._call_llm = fake_call_adv
        adv1 = run_advanced(day=d, force=True)
        assert adv1.get("ok") and adv1.get("model") == ADVANCED_MODEL and adv1.get("key_role") == "backup", adv1
        assert adv_calls["n"] == 1 and adv_calls["pairs"] == [(ADVANCED_MODEL, "test-backup")]
        assert adv1["quality"]["coverage"] == 1.0 and adv1["market_check"]["agree"] is True
        assert adv1["items"][0]["verdict"] == "confirm" and adv1["items"][0]["verdict_label"] == "维持"
        assert adv1["cost"]["billed_credits"] == 0.2 and adv1["cost"]["adv_spent_today"] == 0.2
        adv2 = run_advanced(day=d, force=False)
        assert adv2.get("ok") and adv2["cache"]["hit"] is True and adv2["cost"]["billed_credits"] == 0.0
        assert adv_calls["n"] == 1
        assert load_advanced(d) and load_advanced(d)["schema"] == "ai_forecast_advanced/v1"
        ov = overview()
        assert ov["advanced"]["available"] is True and ov["advanced"]["model"] == ADVANCED_MODEL
    finally:
        _m.OUT_DIR, _m.LATEST, _m.CALL_LOG, _m._call_llm = g_out, g_latest, g_log, g_call
        _m.load_keys = g_keys
        shutil.rmtree(tmp, ignore_errors=True)
    msg = "ai_forecast self-test OK (candidates=%d, model=%s)" % (len(codes), DEFAULT_MODEL)
    print(msg)
    return {"ok": True, "candidates": len(codes), "model": DEFAULT_MODEL, "message": msg}


# ----------------------------------------------------------------- CLI

def _cmd_run(args: argparse.Namespace) -> int:
    res = run(day=args.date, model=args.model, force=args.force)
    slim = {k: v for k, v in res.items() if k not in ("candidates",)}
    if "items" in slim:
        slim["items"] = [
            {"code": x.get("code"), "name": x.get("name"), "stance": x.get("stance_label") or "-",
             "conf": x.get("confidence"), "reasons": x.get("reasons")}
            for x in (res.get("items") or [])
        ]
    print(json.dumps(slim, ensure_ascii=False, indent=1))
    return 0 if res.get("ok") else 1


def _cmd_show(args: argparse.Namespace) -> int:
    doc = load(args.date, model=args.model)
    if not doc:
        print(json.dumps({"ok": False, "error": "not_found", "date": args.date}, ensure_ascii=False))
        return 1
    slim = dict(doc)
    slim["items"] = [
        {"code": x.get("code"), "name": x.get("name"), "stance": x.get("stance_label") or "-",
         "conf": x.get("confidence")} for x in (doc.get("items") or [])
    ]
    print(json.dumps(slim, ensure_ascii=False, indent=1))
    return 0


def _cmd_advanced(args: argparse.Namespace) -> int:
    res = run_advanced(day=args.date, force=args.force)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return 0 if res.get("ok") else 1


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="AI 预测影子层：外部 OpenAI 兼容网关的当日候选次日研判")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--self-test", action="store_true")
    g.add_argument("--run", action="store_true")
    g.add_argument("--advanced", action="store_true")
    g.add_argument("--show", action="store_true")
    ap.add_argument("--date", default=None)
    ap.add_argument("--model", default=None)
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args(argv)
    if args.self_test:
        self_test()
        return 0
    if args.run:
        return _cmd_run(args)
    if args.advanced:
        return _cmd_advanced(args)
    return _cmd_show(args)


if __name__ == "__main__":
    sys.exit(main())
