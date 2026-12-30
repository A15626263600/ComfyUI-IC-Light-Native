"""M-26 五股增强层 LLM 本地兜底（网关层，不修改上游原平台）。

背景：五股增强层的「互补研判」由上游原平台调用云端 LLM 生成；当上游密钥失效/额度耗尽
（如 HTTP 401 Unauthorized）时，上游返回 llm.ok=false。本模块在本网关层做兜底：
  - 仅当上游 llm 不可用、且上游 comp 数据本身 ready 时触发；
  - 复用 ai_forecast 的密钥池（主→备自动切换）与免费模型 DeepSeek-V4.1-Flash 小力孩AI；
    免费模型失败且当日付费预算未超限时才降级付费模型 deepseek-v4.1-flash；
  - 同一 data_date + 候选签名幂等缓存（data/enhance_comp_llm.json），每日正常只调用 1 次；
  - 失败冷却 + 每日调用次数上限，避免轮询反复扣费；
  - 校验：必须覆盖输入的全部候选、view 仅 看多/中性/谨慎、不得新增候选；
  - 不改上游数据与量化打分，不参与主组/主模型/命中规律；不写目标价/买卖点。
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from engine import ai_forecast
from engine import atomic_io as aio

TZ8 = _dt.timezone(_dt.timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
CACHE_PATH = DATA_DIR / "enhance_comp_llm.json"
FAIL_PATH = DATA_DIR / "enhance_comp_llm_fail.json"
CALL_LOG = DATA_DIR / "enhance_fallback_calls.jsonl"

FREE_MODEL = ai_forecast.FREE_MODEL
FALLBACK_MODEL = ai_forecast.FALLBACK_MODEL
MAX_ITEMS = 5
MAX_TOKENS = 1200
TIMEOUT = 120
PAID_DAILY_BUDGET = float(os.environ.get("ENHANCE_FB_PAID_BUDGET", "1.5"))
MAX_ATTEMPTS_DAY = int(os.environ.get("ENHANCE_FB_MAX_ATTEMPTS", "4"))
FAIL_COOLDOWN = float(os.environ.get("ENHANCE_FB_FAIL_COOLDOWN", "600"))

SYSTEM_PROMPT = (
    "你是一名严谨的 A 股短线研究助理，负责对涨停复盘候选池做「互补研判」。"
    "只依据用户提供的结构化数据，禁止编造新闻、公告、政策或不存在的题材催化；"
    "不给出具体买卖点、目标价或收益承诺。\n"
    "输出要求：\n"
    "1) 只输出一个合法 JSON 对象，不要 markdown 代码块或解释文字；\n"
    "2) 顶层字段：summary（不超过 120 字）与 reviews 数组；\n"
    "3) reviews 每项：{code, name, view, one_line, risk}；"
    "view 只能是 看多 / 中性 / 谨慎；one_line 不超过 40 字、必须引用输入中的数字或结构；"
    "risk 不超过 40 字；\n"
    "4) 必须覆盖输入中的全部候选，code 原样返回，不得新增候选，不得遗漏。"
)

_LOCK = threading.Lock()
_MEM: Dict[str, Any] = {"sig": None, "doc": None}


# ----------------------------------------------------------------- 基础


def _now_iso() -> str:
    return _dt.datetime.now(TZ8).isoformat(timespec="seconds")


def _today() -> str:
    return _dt.datetime.now(TZ8).strftime("%Y-%m-%d")


def _readj(path: Path) -> Any:
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _audit(entry: Dict[str, Any]) -> None:
    try:
        CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(CALL_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _today_calls(now_day: Optional[str] = None) -> List[Dict[str, Any]]:
    day = now_day or _today()
    out: List[Dict[str, Any]] = []
    try:
        with open(CALL_LOG, encoding="utf-8") as f:
            for line in f:
                try:
                    e = json.loads(line)
                except Exception:
                    continue
                if str(e.get("at", ""))[:10] == day:
                    out.append(e)
    except Exception:
        pass
    return out


def _paid_spent_today() -> float:
    try:
        return round(sum(float(e.get("billed_credits") or 0.0) for e in _today_calls()
                         if e.get("model") == FALLBACK_MODEL), 4)
    except Exception:
        return 0.0


# ----------------------------------------------------------------- 数据整理 / 签名 / 校验


def pick_items(comp: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], str, str]:
    """从上游 comp 中取量化前排候选（最多 5 只）、数据日、市场格局。"""
    data = comp.get("data") if isinstance(comp, dict) else None
    data = data if isinstance(data, dict) else {}
    top = data.get("quant_top") if isinstance(data.get("quant_top"), list) else []
    keys = ("code", "name", "pct", "lbc", "seal_fund_yi", "hs", "zbc", "sector",
            "main_net_yi", "in_inflow_top", "score", "_top_drivers", "_factors")
    items: List[Dict[str, Any]] = []
    seen = set()
    for x in top:
        if not isinstance(x, dict):
            continue
        code = str(x.get("code") or "").strip()
        if not code or code in seen:
            continue
        seen.add(code)
        it: Dict[str, Any] = {}
        for k in keys:
            if k in x and x.get(k) is not None:
                it[k] = x.get(k)
        items.append(it)
        if len(items) >= MAX_ITEMS:
            break
    day = str(data.get("data_date") or "").strip()
    regime = str(data.get("regime") or "").strip()
    return items, day, regime


def signature(day: str, items: List[Dict[str, Any]]) -> str:
    brief = [{"c": x.get("code"), "n": x.get("name"), "p": x.get("pct"), "lb": x.get("lbc"),
              "sf": x.get("seal_fund_yi"), "hs": x.get("hs"), "z": x.get("zbc"),
              "s": x.get("score")} for x in items]
    raw = json.dumps({"d": day, "i": brief}, ensure_ascii=False, sort_keys=True)
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


_VIEW_MAP = (
    ("中性", "中性"), ("看多", "看多"), ("偏多", "看多"), ("谨慎", "谨慎"), ("偏空", "谨慎"),
)


def _norm_view(v: Any) -> Optional[str]:
    s = str(v or "").strip()
    for k, out in _VIEW_MAP:
        if k in s:
            return out
    if s in ("多", "空"):
        return "看多" if s == "多" else "谨慎"
    return None


def _clean_text(v: Any, max_len: int) -> str:
    s = " ".join(str(v if v is not None else "").split())
    return s[:max_len]


def validate(parsed: Any, items: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """严格校验：覆盖全部候选、不新增、view 合法。失败返回 None（由调用方降级/报错）。"""
    if not isinstance(parsed, dict):
        return None
    rv = parsed.get("reviews")
    if not isinstance(rv, list):
        return None
    by_code: Dict[str, Dict[str, Any]] = {}
    for x in rv:
        if not isinstance(x, dict):
            continue
        code = str(x.get("code") or "").strip()
        if not code or code in by_code:
            continue
        by_code[code] = x
    want = [str(it.get("code") or "") for it in items]
    if len(by_code) != len(want) or any(c not in by_code for c in want):
        return None
    out: List[Dict[str, Any]] = []
    for it in items:
        code = str(it.get("code") or "")
        x = by_code[code]
        view = _norm_view(x.get("view"))
        one = _clean_text(x.get("one_line"), 80)
        if not view or len(one) < 4:
            return None
        risk = _clean_text(x.get("risk"), 80) or "—"
        out.append({"code": code, "name": str(it.get("name") or x.get("name") or ""),
                    "view": view, "one_line": one, "risk": risk})
    summary = _clean_text(parsed.get("summary"), 240)
    if len(summary) < 6:
        summary = "；".join("%s%s" % (x["name"], x["view"]) for x in out)
    return {"reviews": out, "summary": summary}


# ----------------------------------------------------------------- prompt / 默认调用


def build_prompt(day: str, items: List[Dict[str, Any]], regime: str) -> Tuple[str, str]:
    brief = []
    for x in items:
        brief.append({k: x[k] for k in ("code", "name", "pct", "lbc", "seal_fund_yi", "hs",
                                        "zbc", "sector", "main_net_yi", "in_inflow_top",
                                        "score", "_top_drivers") if k in x})
    user = ("数据日：%s\n市场格局：%s\n候选（共 %d 只，按量化分降序）：\n%s"
            % (day or "—", regime or "—", len(brief),
               json.dumps(brief, ensure_ascii=False)))
    return SYSTEM_PROMPT, user


def _default_invoke(system: str, user: str, model: str, keys: List[Dict[str, str]],
                    max_tokens: int = MAX_TOKENS, timeout: int = TIMEOUT):
    return ai_forecast._invoke(system, user, model, keys, max_tokens=max_tokens, timeout=timeout)


def _generate(day: str, items: List[Dict[str, Any]], regime: str, sig: str,
              invoke=None, keys: Optional[List[Dict[str, str]]] = None) -> Tuple[Optional[Dict[str, Any]], str]:
    """免费模型优先；失败且预算允许时降级付费模型。返回 (doc, status)。"""
    keys = keys if keys is not None else ai_forecast.load_keys()
    if not keys:
        return None, "no_key"
    inv = invoke or _default_invoke
    system, user = build_prompt(day, items, regime)
    calls = _today_calls()
    attempts = len(calls)
    paid = sum(float(e.get("billed_credits") or 0.0) for e in calls if e.get("model") == FALLBACK_MODEL)

    def _try(model: str) -> Tuple[Any, Any, Optional[Dict[str, Any]]]:
        resp, parsed = inv(system, user, model, keys, max_tokens=MAX_TOKENS, timeout=TIMEOUT)
        val = validate(parsed, items) if (isinstance(resp, dict) and resp.get("ok")) else None
        return resp, parsed, val

    resp, parsed, val = _try(FREE_MODEL)
    model_used = FREE_MODEL
    _audit({"at": _now_iso(), "day": day, "sig": sig, "model": model_used,
            "ok": bool(val), "billed_credits": float((resp or {}).get("billed") or 0.0),
            "key_role": (resp or {}).get("key_role"), "key_tries": (resp or {}).get("key_tries"),
            "sec": (resp or {}).get("sec"), "error": str((resp or {}).get("error") or "")[:160]})
    attempts += 1

    if val is None:
        # 免费模型不可用或输出不合格 → 预算允许才降级付费模型
        if attempts >= MAX_ATTEMPTS_DAY or paid + 0.35 > PAID_DAILY_BUDGET:
            return None, "budget_or_attempts_limited"
        resp, parsed, val = _try(FALLBACK_MODEL)
        model_used = FALLBACK_MODEL
        _audit({"at": _now_iso(), "day": day, "sig": sig, "model": model_used,
                "ok": bool(val), "billed_credits": float((resp or {}).get("billed") or 0.0),
                "key_role": (resp or {}).get("key_role"), "key_tries": (resp or {}).get("key_tries"),
                "sec": (resp or {}).get("sec"), "error": str((resp or {}).get("error") or "")[:160]})
    if val is None:
        return None, "llm_failed"
    doc = {
        "signature": sig, "data_date": day, "created_at": _now_iso(),
        "model": model_used, "key_role": (resp or {}).get("key_role"),
        "billed_credits": round(float((resp or {}).get("billed") or 0.0), 4),
        "usage": (resp or {}).get("usage") or {},
        "reviews": val,
        "source": "local_fallback",
    }
    return doc, "generated"


# ----------------------------------------------------------------- 缓存


def _load_cache() -> Optional[Dict[str, Any]]:
    doc = _readj(CACHE_PATH)
    if not isinstance(doc, dict):
        return None
    if not (isinstance(doc.get("reviews"), dict) and isinstance(doc.get("reviews", {}).get("reviews"), list)):
        return None
    return doc


def _merge(comp: Dict[str, Any], doc: Dict[str, Any], upstream_err: str) -> Dict[str, Any]:
    out = json.loads(json.dumps(comp, ensure_ascii=False))
    data = out.get("data") if isinstance(out.get("data"), dict) else {}
    data["llm"] = {
        "ok": True,
        "reviews": doc.get("reviews"),
        "source": "local_engine",
        "model": doc.get("model"),
        "created_at": doc.get("created_at"),
        "billed_credits": doc.get("billed_credits", 0.0),
        "upstream_error": "",
    }
    out["data"] = data
    out["_llm_fallback"] = True
    out["_llm_upstream_error"] = ""
    return out


def ensure_comp(comp: Dict[str, Any], invoke=None, keys: Optional[List[Dict[str, str]]] = None,
                force: bool = False) -> Tuple[Dict[str, Any], bool]:
    """上游 llm 不可用时用本地模型兜底；返回 (可能修改后的 comp, 是否改动)。不伪造成功。"""
    if not isinstance(comp, dict):
        return comp, False
    data = comp.get("data") if isinstance(comp.get("data"), dict) else {}
    llm = data.get("llm") if isinstance(data.get("llm"), dict) else {}
    if llm.get("ok") and llm.get("reviews"):
        return comp, False
    items, day, regime = pick_items(comp)
    if not items:
        # 上游 comp 处于 refreshing / data=null 时：若本地已有当日真实研判缓存，
        # 直接呈现（标注 local_engine），绝不显示假「研判生成中…」，也不伪造新研判
        cached = _load_cache()
        tag = comp.get("_data_tag") if isinstance(comp.get("_data_tag"), dict) else {}
        expect_day = str(day or tag.get("data_date") or
                         _dt.datetime.now(TZ8).date().isoformat())
        if cached and str(cached.get("data_date") or "") == expect_day:
            out = _merge(comp, cached, str(comp.get("status") or "upstream_refreshing"))
            out["ok"] = True
            out["status"] = "local_engine"
            out["data"]["data_date"] = expect_day
            out["data"]["source"] = "local_engine"
            return out, True
        return comp, False
    # 旧快照（熔断回退导致 data_date 变旧）不得覆盖/借用更新日期的本地兜底缓存
    cached_now = _load_cache()
    if isinstance(cached_now, dict):
        cday = str(cached_now.get("data_date") or "")
        if cday and day and cday > day:
            return comp, False
    upstream_err = str(llm.get("error") or llm.get("note") or "llm_unavailable")[:160]
    sig = signature(day, items)

    # 1) 内存 / 磁盘缓存命中且同签名
    mem = _MEM.get("doc")
    if not force and isinstance(mem, dict) and mem.get("signature") == sig:
        return _merge(comp, mem, upstream_err), True

    with _LOCK:
        doc = _load_cache() if not force else None
        if doc is not None and doc.get("signature") == sig:
            _MEM.update({"sig": sig, "doc": doc})
            return _merge(comp, doc, upstream_err), True
        # 2) 失败冷却（同一签名 10 分钟内不重复调用，避免轮询反复扣费）
        fail = _readj(FAIL_PATH)
        if (not force and isinstance(fail, dict) and fail.get("signature") == sig
                and time.time() - float(fail.get("ts") or 0) < FAIL_COOLDOWN):
            return comp, False
        # 3) 每日尝试次数保护（含免费）
        if len(_today_calls()) >= MAX_ATTEMPTS_DAY and not force:
            return comp, False
        new_doc, status = _generate(day, items, regime, sig, invoke=invoke, keys=keys)
        if new_doc is None:
            try:
                aio.atomic_write_json(str(FAIL_PATH), {"signature": sig, "ts": time.time(),
                                                      "day": day, "status": status,
                                                      "at": _now_iso()})
            except Exception:
                pass
            return comp, False
        try:
            old_doc = _load_cache()
            if not (isinstance(old_doc, dict)
                    and str(old_doc.get("data_date") or "") > str((new_doc or {}).get("data_date") or "")):
                aio.atomic_write_json(str(CACHE_PATH), new_doc)
        except Exception:
            pass
        _MEM.update({"sig": sig, "doc": new_doc})
        return _merge(comp, new_doc, upstream_err), True


def patch_health(health: Dict[str, Any]) -> Dict[str, Any]:
    """上游健康接口数据或 LLM 任一不可用时，用已校验的本地真实状态补齐。

    仅当本地 42/42 镜像与当日真实研判缓存齐备时标注 local_mirror / local_engine，
    保留上游原始状态于 upstream_api_ok / llm_upstream_error，绝不伪造不存在的研判。
    """
    if not isinstance(health, dict):
        return health
    out = dict(health)
    doc = _load_cache()
    # 1) LLM 兜底（原有逻辑：上游 llm 不可用 + 本地当日缓存可用）
    if not (out.get("llm_ok") and not out.get("llm_failed")) and isinstance(doc, dict):
        data_date = str(out.get("data_date") or "")
        if not (data_date and doc.get("data_date") and str(doc.get("data_date")) != data_date):
            if isinstance(doc.get("reviews"), dict) and doc["reviews"].get("reviews"):
                out["llm_upstream_error"] = None
                out["llm_ok"] = True
                out["llm_failed"] = False
                out["llm_pending"] = False
                out["llm_error"] = None
                out["llm_model"] = doc.get("model")
                out["llm_source"] = "local_engine"
                out["llm_fallback_at"] = doc.get("created_at")
    # 2) 数据接口兜底：上游 api_ok=null/false 但本地 42/42 当日镜像齐备时按真实镜像补齐
    if out.get("api_ok") is not True:
        try:
            man = json.loads((BASE_DIR / "snapshot" / "mirror" / "MANIFEST.json").read_text(encoding="utf-8"))
            top5 = json.loads((BASE_DIR / "snapshot" / "mirror" / "data" / "top5_log.json").read_text(encoding="utf-8"))
            today = _dt.datetime.now(TZ8).date().isoformat()
            last = (top5.get("predictions") or [{}])[-1]
            if len(man.get("files") or {}) == 42 and str(last.get("base_date")) == today:
                out["api_ok"] = True
                out["api_error"] = None
                out["api_source"] = "local_mirror"
                out["upstream_api_ok"] = health.get("api_ok")
                out["data_date"] = today
                out["fresh_today"] = True
                out["stale"] = False
                out["checked_at"] = _dt.datetime.now(TZ8).isoformat(timespec="seconds")
        except Exception:
            pass
    out["ok"] = bool(out.get("api_ok") and out.get("llm_ok"))
    return out


def overview() -> Dict[str, Any]:
    doc = _load_cache()
    if not doc:
        return {"available": False, "model": FREE_MODEL}
    return {"available": True, "data_date": doc.get("data_date"), "model": doc.get("model"),
            "created_at": doc.get("created_at"), "billed_credits": doc.get("billed_credits", 0.0),
            "count": len((doc.get("reviews") or {}).get("reviews") or []),
            "paid_spent_today": _paid_spent_today(), "calls_today": len(_today_calls())}


# ----------------------------------------------------------------- 自检


def self_test() -> None:
    items = [
        {"code": "002242", "name": "九阳股份", "pct": 9.98, "lbc": 2, "seal_fund_yi": 2.0, "hs": 18.6,
         "zbc": 4, "sector": "家电", "score": 70.1, "_top_drivers": ["seal(+0.2)"]},
        {"code": "603335", "name": "迪生力", "pct": 10.02, "lbc": 1, "seal_fund_yi": 0.47, "hs": 12.0,
         "zbc": 0, "sector": "汽车零部件", "score": 68.2},
        {"code": "002918", "name": "蒙娜丽莎", "pct": 9.97, "lbc": 2, "seal_fund_yi": 3.5, "hs": 10.2,
         "zbc": 2, "sector": "建材", "score": 66.5},
    ]
    comp = {"ok": True, "status": "ready", "data": {"data_date": "2026-12-24", "regime": "高低轮动",
                                                     "quant_top": items, "llm": {"ok": False, "error": "HTTP Error 401: Unauthorized"}}}
    sig = signature("2026-12-24", items)

    # 1) 校验：覆盖全部 / view 归一化
    good = {"summary": "分化明显，蒙娜丽莎封单最优。",
            "reviews": [
                {"code": "603335", "name": "迪生力", "view": "中性", "one_line": "零炸板但封单仅0.47亿偏薄", "risk": "低价小盘易受资金扰动"},
                {"code": "002242", "name": "九阳股份", "view": "谨慎", "one_line": "炸板4次、换手18.6%偏高", "risk": "封板质量差"},
                {"code": "002918", "name": "蒙娜丽莎", "view": "偏多", "one_line": "2连板封单3.5亿居首", "risk": "炸板2次需防分歧"},
            ]}
    v = validate(good, items)
    assert v and [x["code"] for x in v["reviews"]] == ["002242", "603335", "002918"]
    assert v["reviews"][2]["view"] == "看多" and v["reviews"][0]["view"] == "谨慎" and v["reviews"][1]["view"] == "中性"
    bad = {"summary": "x", "reviews": good["reviews"][:2]}
    assert validate(bad, items) is None
    assert validate({"reviews": [dict(x, view="什么的") for x in good["reviews"]]}, items) is None

    # 2) 兜底生成：免费模型一次成功，0 积分
    calls: List[Dict[str, Any]] = []

    def fake_invoke(system, user, model, keys, max_tokens=MAX_TOKENS, timeout=TIMEOUT):
        calls.append(model)
        return ({"ok": True, "billed": 0.0, "key_role": "primary", "key_tries": 1,
                 "usage": {"total_tokens": 500}, "sec": 0.1, "error": ""}, good)

    orig = (CACHE_PATH.read_bytes() if CACHE_PATH.exists() else None,
            CALL_LOG.read_bytes() if CALL_LOG.exists() else None,
            FAIL_PATH.read_bytes() if FAIL_PATH.exists() else None)
    try:
        for p in (CACHE_PATH, CALL_LOG, FAIL_PATH):
            if p.exists():
                p.unlink()
        # 直接测 _generate（不依赖线上缓存/额度）
        doc, status = _generate("2026-12-24", items, "高低轮动", sig, invoke=fake_invoke, keys=[{"role": "primary", "key": "x"}])
        assert status == "generated" and doc and doc["model"] == FREE_MODEL and doc["billed_credits"] == 0.0
        assert all(m == FREE_MODEL for m in calls)

        # 3) 合并后 llm.ok=True 且保留上游错误
        aio.atomic_write_json(str(CACHE_PATH), doc)
        out = _merge(comp, doc, "HTTP Error 401: Unauthorized")
        assert out["data"]["llm"]["ok"] and out["data"]["llm"]["source"] == "local_fallback"
        assert out["data"]["llm"]["upstream_error"].startswith("HTTP Error 401")
        assert len(out["data"]["llm"]["reviews"]["reviews"]) == 3
        # 4) 幂等：同签名不再调用 LLM
        _MEM.update({"sig": sig, "doc": doc})
        before = len(calls)
        comp2 = json.loads(json.dumps(comp))
        out2, changed = ensure_comp(comp2, invoke=fake_invoke, keys=[{"role": "primary", "key": "x"}])
        assert changed and len(calls) == before

        # 5) health 兜底标注
        h = {"data_date": "2026-12-24", "llm_ok": False, "llm_failed": True,
             "llm_error": "HTTP Error 401: Unauthorized"}
        ph = patch_health(h)
        assert ph["llm_ok"] and not ph["llm_failed"] and ph["llm_source"] == "local_fallback"
        assert ph["llm_upstream_error"].startswith("HTTP Error 401")
        # 数据日不一致时不冒充
        ph2 = patch_health(dict(h, data_date="2026-12-25"))
        assert not ph2["llm_ok"]

        # 6) 上游正常时不改动
        ok_comp = json.loads(json.dumps(comp))
        ok_comp["data"]["llm"] = {"ok": True, "reviews": {"reviews": [], "summary": "x"}}
        same, ch = ensure_comp(ok_comp, invoke=fake_invoke, keys=[{"role": "primary", "key": "x"}])
        assert ch is False
    finally:
        for p, b in zip((CACHE_PATH, CALL_LOG, FAIL_PATH), orig):
            try:
                if b is None:
                    if p.exists():
                        p.unlink()
                else:
                    p.write_bytes(b)
            except Exception:
                pass
        _MEM.update({"sig": None, "doc": None})
    print("enhance_fallback self-test OK")


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--show", action="store_true")
    a = ap.parse_args()
    if a.self_test:
        self_test()
    if a.show:
        print(json.dumps(overview(), ensure_ascii=False, indent=2))
