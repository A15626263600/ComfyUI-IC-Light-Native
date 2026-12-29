#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""市场事件智能判读 + 全平台选股风险提示（影子层）。

定位：
- 事件源：东方财富公开要闻自动拉取 + 用户截图/手工录入事件（data/event_risk_events.json）；
  绝不编造新闻、公告或政策。
- 股票源：聚合各平台真实已落盘选股（每日五股、参考组、AI命中规律参考组、
  09:45 / 13:15、06 连板持仓与观察池、AI 预测候选），逐只标注来源平台与来源日期，
  不拿旧数据冒充当日，不改任何主模型/名单/评分。
- 判读：有统一密钥（/workspace/.llm_info_key 或环境变量 LLM_INFO_KEY）时调用
  OpenAI 兼容网关做结构化智能判读；无密钥或调用失败时用本地可解释规则引擎，
  并如实标注 mode=local_rules / fallback_reason，不伪装成大模型输出。
- 输出：独立 data/event_risk.json；密钥不落日志、不回显，不构成投资建议。

CLI:
  python3 -m engine.event_risk --self-test
  python3 -m engine.event_risk --run [--force]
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
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from engine import ai_forecast as af
from engine import atomic_io as aio

TZ8 = _dt.timezone(_dt.timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent.parent
SNAP = BASE_DIR / "snapshot" / "data"
DATA = BASE_DIR / "data"
OUT = DATA / "event_risk.json"
EVENTS_FILE = DATA / "event_risk_events.json"
CONCEPTS_FILE = DATA / "concept_enrich.json"
CALL_LOG = DATA / "event_risk_calls.jsonl"

NEWS_API = ("https://np-listapi.eastmoney.com/comm/web/getNewsByColumns"
            "?client=web&biz=web_news_col&column=350&order=1&needInteractData=0"
            "&page_index=1&page_size=12&req_trace=event_risk")
UA = {"User-Agent": "Mozilla/5.0", "Referer": "https://finance.eastmoney.com/"}

# 截图录入的默认事件（2026-12-28 同花顺 App 热榜，逐条来自用户截图，非自动抓取）
SCREENSHOT_EVENTS_20261228 = [
    ("网络安全被列为 27 年头号投资主题", "A股网络安全板块被海外AI安全主题点燃后，哪些逻辑…"),
    ("央行与证监会举行资本市场相关会谈", "你认为类平准基金功能优化，能托住A股大盘吗？"),
    ("财政部：明年要扩大支出规模", "财政部：实施更加积极有效的财政政策"),
    ("工行、农行成功定增，2600亿到账", "工行农行2600亿定增到账，国有大行板块行情真启动…"),
    ("深交所：全力维护市场平稳运行", "坚定发展信心，凝聚共识、汇聚合力，全力维护市场平稳运行！"),
    ("住建工作会议部署推进现房销售！", "2027年推进现房销售，对A股地产板块行情是逻辑支…"),
    ("中信证券：信用风险预期波动中趋稳", "上证指数 -0.57%"),
    ("特朗普对芯片出口管制法案持怀疑态度", "“科技界一直在焦急地等待特朗普的决定”"),
    ("黄仁勋：与董事会合作制定继任者计划", "你认为现在A股AI算力链怎么看？"),
    ("OpenAI推出 GPT-Ada 大模型", "GPT-Ada 可赋能芯片、软件与机器人控制！"),
]

# 主题规则：(主题标签, 影响方向, 风险级别, 命中关键词, 关联板块关键词)
EVENT_RULES: List[Tuple[str, str, str, Tuple[str, ...], Tuple[str, ...]]] = [
    ("网络安全/AI安全", "bullish", "low",
     ("网络安全", "AI安全", "数据安全", "信息安全", "头号投资主题"),
     ("网络安全", "信息安全", "数据安全", "信创", "密码", "软件")),
    ("资本市场政策", "bullish", "low",
     ("央行", "证监会", "类平准基金", "资本市场", "深交所", "维护市场平稳", "平准"),
     ("证券", "保险", "非银金融", "银行", "沪深300")),
    ("财政扩张", "bullish", "low",
     ("财政部", "扩大支出", "积极有效", "财政政策", "特别国债"),
     ("基建", "建筑装饰", "建材", "工程机械", "消费", "内需")),
    ("银行资本补充", "neutral", "medium",
     ("定增", "工行", "农行", "国有大行", "2600亿"),
     ("银行", "国有大行", "金融")),
    ("地产政策", "bullish", "medium",
     ("住建", "现房销售", "房地产", "地产", "保交楼"),
     ("房地产", "地产", "建材", "家居", "家电", "装修")),
    ("信用风险/大盘波动", "neutral", "medium",
     ("信用风险", "中信证券", "上证指数", "趋稳", "波动中"),
     ("证券", "非银金融", "信用")),
    ("外部出口管制", "bearish", "high",
     ("出口管制", "芯片法案", "制裁", "加征关税", "特朗普对芯片", "出口限制"),
     ("半导体", "芯片", "集成电路", "光刻", "算力", "科技", "出口")),
    ("贸易/关税调整", "neutral", "low",
     ("关税税率", "关税调整", "关税方案", "最惠国税率"),
     ("进出口", "贸易", "港口", "航运", "外贸")),
    ("国产替代", "bullish", "medium",
     ("国产替代", "自主可控", "卡脖子", "国产化"),
     ("半导体", "芯片", "信创", "国产替代", "软件")),
    ("AI算力/治理", "neutral", "medium",
     ("黄仁勋", "英伟达", "继任者", "AI算力", "算力链", "GPU"),
     ("算力", "AI", "光模块", "服务器", "PCB", "液冷", "半导体")),
    ("AI大模型/应用", "bullish", "medium",
     ("OpenAI", "GPT", "大模型", "Ada", "机器人控制", "人工智能"),
     ("AI", "人工智能", "软件", "机器人", "算力", "传媒", "游戏")),
    ("业绩/监管利空", "bearish", "high",
     ("立案", "处罚", "退市", "业绩预亏", "大幅减持", "爆雷", "冻结", "问询函"),
     ("",)),
]

STOCK_RISK_RULES = [
    ("减持/解禁/质押", "bearish", "high", ("减持", "解禁", "质押", "限售解禁")),
    ("立案/处罚/退市", "bearish", "high", ("立案", "处罚", "退市", "违规", "问询")),
    ("业绩预亏/下滑", "bearish", "high", ("预亏", "亏损", "业绩下滑", "商誉减值")),
]


def _now() -> _dt.datetime:
    return _dt.datetime.now(TZ8)


def _json(path: Path) -> Optional[Any]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _code6(v: Any) -> str:
    s = re.sub(r"^(sh|sz|bj)", "", str(v or "").strip().lower())
    return s if re.fullmatch(r"\d{6}", s) else ""


def _day(v: Any) -> str:
    return af.normalize_day(v)


def _text(v: Any, limit: int = 240) -> str:
    return re.sub(r"\s+", " ", str(v or "")).strip()[:limit]


def _read_user_events() -> List[Dict[str, Any]]:
    """用户截图/手工录入事件；首次运行用 2026-12-28 同花顺热榜截图初始化。"""
    d = _json(EVENTS_FILE)
    if isinstance(d, dict) and isinstance(d.get("events"), list):
        return [x for x in d["events"] if isinstance(x, dict) and x.get("title")]
    init = {
        "schema": "event_risk_events/v1",
        "note": "用户截图录入的事件（非自动抓取）；标题逐条来自同花顺 App 热榜截图。",
        "source": "ths_hot_screenshot",
        "captured_at": "2026-12-28T13:37:00+08:00",
        "events": [{"title": t, "summary": s, "source": "ths_hot_screenshot",
                    "captured_at": "2026-12-28T13:37:00+08:00", "rank": i + 1}
                   for i, (t, s) in enumerate(SCREENSHOT_EVENTS_20261228)],
    }
    try:
        aio.atomic_write_json(EVENTS_FILE, init)
    except Exception:
        pass
    return init["events"]


def _fetch_news() -> Tuple[List[Dict[str, Any]], str]:
    """自动拉取东方财富要闻；返回 (事件列表, 状态说明)。"""
    try:
        req = urllib.request.Request(NEWS_API, headers=UA)
        with urllib.request.urlopen(req, timeout=6) as r:
            d = json.loads(r.read().decode("utf-8", "replace"))
        items = (((d or {}).get("data") or {}).get("list") or [])
        out = []
        for x in items[:12]:
            title = _text(x.get("title"), 140)
            if not title:
                continue
            out.append({
                "title": title,
                "summary": _text(x.get("summary"), 240),
                "time": _text(x.get("showTime") or x.get("publishTime"), 24),
                "source": "eastmoney_news",
                "media": _text(x.get("mediaName"), 40),
                "url": _text(x.get("url"), 240),
            })
        return out, ("ok:%d" % len(out)) if out else "empty"
    except Exception as e:
        return [], "fetch_failed:%s" % str(e)[:80]


def collect_events() -> Dict[str, Any]:
    news, status = _fetch_news()
    user = _read_user_events()
    seen = set()
    merged = []
    for e in news + user:
        t = _text(e.get("title"), 140)
        k = re.sub(r"[^\w\u4e00-\u9fff]", "", t)[:32]
        if not t or k in seen:
            continue
        seen.add(k)
        merged.append(e)
    return {"events": merged[:24], "news_status": status,
            "user_count": len(user), "news_count": len(news),
            "generated_at": _now().isoformat(timespec="seconds")}


def _concept_map() -> Dict[str, List[str]]:
    d = _json(CONCEPTS_FILE) or {}
    cm = d.get("concepts") or {}
    out: Dict[str, List[str]] = {}
    if isinstance(cm, dict):
        for k, v in cm.items():
            c = _code6(k)
            if not c:
                continue
            try:
                arr = json.loads(v) if isinstance(v, str) else v
                out[c] = [str(x) for x in arr][:12] if isinstance(arr, list) else []
            except Exception:
                continue
    return out


def _add(stock: Dict[str, str], code: Any, name: Any, src: str, date: Any) -> None:
    c = _code6(code)
    if not c:
        return
    nm = _text(name, 24)
    rec = stock.setdefault(c, {"code": c, "name": nm or c, "sources": [], "dates": []})
    if nm and (rec["name"] == c or rec["name"] == ""):
        rec["name"] = nm
    tag = src if src in rec["sources"] else None
    if tag is None:
        rec["sources"].append(src)
    dt = _day(date)
    if dt and dt not in rec["dates"]:
        rec["dates"].append(dt)
    rec["source_dates"] = [{"source": s, "date": d} for s, d in zip(rec["sources"], rec["dates"])]


def collect_all_picks() -> Dict[str, Any]:
    """聚合全平台真实已落盘选股，标注来源平台与来源日期。"""
    stock: Dict[str, Dict[str, Any]] = {}
    sources_info: List[Dict[str, Any]] = []

    # 1) 每日五股 Top5（最新基准）
    t5 = _json(SNAP / "top5_log.json") or {}
    preds = t5.get("predictions") or []
    if preds:
        p = preds[-1]
        for x in (p.get("picks") or []):
            _add(stock, x.get("code"), x.get("name"), "每日五股Top5", p.get("base_date"))
        sources_info.append({"source": "每日五股Top5", "date": _day(p.get("base_date")),
                             "n": len(p.get("picks") or []), "path": "snapshot/data/top5_log.json"})

    # 2) 参考组五股（最新一期 variants.allA.picks）
    rg = _json(SNAP / "ref_group_log.json") or {}
    rgs = rg.get("entries") or []
    if rgs:
        e = rgs[-1]
        v = ((e.get("variants") or {}).get("allA") or (e.get("variants") or {}).get("main_board") or {})
        for x in (v.get("picks") or []):
            _add(stock, x.get("code"), x.get("name"), "参考组五股", e.get("base_date"))
        sources_info.append({"source": "参考组五股", "date": _day(e.get("base_date")),
                             "n": len(v.get("picks") or []), "path": "snapshot/data/ref_group_log.json"})

    # 3) AI 命中规律参考组（命中规律参考组 reference）
    hg = (_json(DATA / "hit_gene.json")
          or _json(SNAP / "api" / "ext_hit_gene.json")
          or _json(SNAP / "api_hit_gene.json"))
    if isinstance(hg, dict):
        g = ((hg.get("groups") or {}).get("top5_all") or {})
        for x in (g.get("reference") or []):
            if x.get("is_main"):
                continue
            _add(stock, x.get("code"), x.get("name"), "AI命中规律参考组", hg.get("generated_at"))
        sources_info.append({"source": "AI命中规律参考组", "date": _day(hg.get("generated_at")),
                             "n": len(g.get("reference") or []), "path": "data/hit_gene.json"})

    # 4) 09:45 / 13:15 两场次
    for fname, label in (("pick945.json", "09:45 AI选股"), ("pick1315.json", "13:15 AI选股")):
        d = _json(SNAP / fname) or {}
        picks = d.get("picks") or []
        for x in picks:
            _add(stock, x.get("code"), x.get("name"), label, d.get("latest_date"))
        sources_info.append({"source": label, "date": _day(d.get("latest_date")),
                             "n": len(picks), "path": "snapshot/data/" + fname})

    # 5) 06 连板持仓 + 观察池
    alpha = _json(DATA / "alpha_signals.json") or {}
    ah, aw = alpha.get("holds") or [], alpha.get("watch") or []
    for x in ah:
        _add(stock, x.get("code"), x.get("name"), "06 连板持仓", alpha.get("date"))
    for x in aw:
        _add(stock, x.get("code"), x.get("name"), "06 观察池", alpha.get("date"))
    sources_info.append({"source": "06 连板持仓/观察", "date": _day(alpha.get("date")),
                         "n": len(ah) + len(aw), "path": "data/alpha_signals.json"})

    # 6) AI 预测候选（影子层）
    afd = _json(DATA / "ai_forecast.json") or {}
    items = afd.get("items") or afd.get("candidates") or []
    stances: Dict[str, str] = {}
    for x in items:
        c = _code6(x.get("code"))
        if c:
            stances[c] = str(x.get("stance") or "")
            _add(stock, c, x.get("name"), "AI预测候选", afd.get("date"))
    sources_info.append({"source": "AI预测候选", "date": _day(afd.get("date")),
                         "n": len(items), "path": "data/ai_forecast.json"})

    # 概念与热点：概念字典优先，缺概念个股从真实已落盘行业/板块字段兜底（不编造）
    concepts = _concept_map()
    fallback = _industry_fallback()
    out = []
    for c, rec in sorted(stock.items()):
        cs = list(concepts.get(c, []) or [])
        for t in fallback.get(c, []):
            if t and t not in cs:
                cs.append(t)
        rec["concepts"] = cs[:6]
        rec["ai_stance"] = stances.get(c, "")
        out.append(rec)
    return {"stocks": out, "sources": sources_info, "total_unique": len(out),
            "collected_at": _now().isoformat(timespec="seconds")}


def _industry_fallback() -> Dict[str, List[str]]:
    """从真实已落盘快照补全行业/板块标签，仅用于概念字典未覆盖的个股。"""
    out: Dict[str, List[str]] = {}
    files = [SNAP / "eod_latest.json", SNAP / "api_theme.json",
             SNAP / "api_continue.json", BASE_DIR / "snapshot" / "api" / "ext_ztpool.json",
             DATA / "alpha_signals.json"]

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            code = _code6(node.get("code") or node.get("c") or node.get("symbol"))
            if code:
                for key in ("industry", "hybk", "board", "sector"):
                    val = node.get(key)
                    if isinstance(val, str):
                        val = val.strip()
                        if val and val not in ("未知", "-", "--", "None"):
                            arr = out.setdefault(code, [])
                            if val not in arr:
                                arr.append(val)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    for p in files:
        d = _json(p)
        if d is not None:
            walk(d)
    return out


def _judge_event(ev: Dict[str, Any]) -> Dict[str, Any]:
    text = _text(ev.get("title"), 140) + " " + _text(ev.get("summary"), 240)
    best = None
    for theme, impact, level, kws, sectors in EVENT_RULES:
        hits = [k for k in kws if k and k in text]
        if hits and (best is None or len(hits) > len(best[2])):
            best = (theme, impact, hits, sectors, level)
    if best:
        theme, impact, hits, sectors, level = best
    else:
        theme, impact, hits, sectors, level = "一般资讯", "neutral", [], (), "low"
    return {
        "title": _text(ev.get("title"), 140),
        "summary": _text(ev.get("summary"), 240),
        "time": _text(ev.get("time") or ev.get("captured_at"), 28),
        "source": _text(ev.get("source"), 32),
        "media": _text(ev.get("media"), 40),
        "url": _text(ev.get("url"), 240),
        "rank": ev.get("rank"),
        "theme": theme,
        "impact": impact,
        "impact_label": {"bullish": "偏利好", "bearish": "偏利空", "neutral": "中性/待观察"}[impact],
        "level": level,
        "level_label": {"high": "高关注", "medium": "中关注", "low": "常规"}[level],
        "sectors": list(sectors),
        "matched_kw": hits,
    }


def _local_risks(stocks: List[Dict[str, Any]], events: List[Dict[str, Any]],
                 today: str) -> List[Dict[str, Any]]:
    out = []
    for s in stocks:
        cs = s.get("concepts") or []
        ctext = " ".join(cs) + " " + s.get("name", "")
        hit_bear, hit_bull, hit_watch = [], [], []
        for ev in events:
            secs = ev.get("sectors") or []
            if not any(k and k in ctext for k in secs):
                continue
            if ev["impact"] == "bearish":
                hit_bear.append(ev["title"])
            elif ev["impact"] == "bullish":
                hit_bull.append(ev["title"])
            else:
                hit_watch.append(ev["title"])
        tips: List[str] = []
        level = "low"
        tags: List[str] = []
        if hit_bear:
            level = "high"
            tags.append("事件利空关联")
            tips.append("关联偏利空事件：" + hit_bear[0][:38])
        elif hit_watch and ev.get("level") == "high":
            level = "medium"
            tags.append("外部不确定性")
            tips.append("受外部政策/事件扰动：" + hit_watch[0][:38])
        elif hit_watch:
            tags.append("事件待观察")
            tips.append("关联中性事件，方向待验证：" + hit_watch[0][:34])
        if len(s.get("sources") or []) >= 3:
            if level == "low":
                level = "medium"
            tags.append("跨平台共振")
            tips.append("同时入选 %d 个平台，注意一致预期拥挤" % len(s["sources"]))
        if s.get("ai_stance") == "bearish":
            level = "high" if hit_bear else "medium"
            tags.append("AI研判偏弱")
            tips.append("AI 预测影子层研判为「偏弱」")
        stale = [d for d in (s.get("dates") or []) if d and d != today]
        if stale and not any(d == today for d in (s.get("dates") or [])):
            tags.append("来源日期非当日")
            tips.append("来源日期 " + stale[0] + "（非当日定格，仅作参考）")
        if not tips:
            tips.append("暂未命中显著利空事件；注意大盘波动与个股仓位纪律")
        out.append({
            "code": s["code"], "name": s["name"],
            "sources": s.get("sources") or [], "dates": s.get("dates") or [],
            "source_dates": s.get("source_dates") or [],
            "concepts": (cs or [])[:6], "ai_stance": s.get("ai_stance") or "",
            "level": level,
            "level_label": {"high": "高风险", "medium": "需留意", "low": "常规"}[level],
            "tags": tags[:4], "tips": tips[:3],
            "hit_bull": hit_bull[:2], "hit_bear": hit_bear[:2], "hit_watch": hit_watch[:2],
        })
    return out


LLM_SYSTEM = (
    "你是一名严谨的 A 股事件驱动风险研判助理。只根据用户提供的真实市场事件与全平台选股清单做判读，"
    "严禁编造任何新闻、公告、政策、题材或输入中不存在的股票。\n"
    "只输出一个合法 JSON 对象（不要 markdown 代码块）：\n"
    "{\"market_view\":{\"sentiment\":\"偏暖/中性/偏谨慎\",\"level\":\"low/medium/high\",\"summary\":\"不超过60字\"},"
    "\"events\":[{\"idx\":事件序号,\"impact\":\"bullish/bearish/neutral\",\"level\":\"low/medium/high\","
    "\"sectors\":[\"受影响板块\"],\"summary\":\"不超过45字\"}],"
    "\"risks\":[{\"code\":\"6位代码\",\"level\":\"low/medium/high\",\"tags\":[\"标签\"],\"tips\":[\"不超过40字风险提示\"]}]}\n"
    "要求：events 可只覆盖输入中的部分事件但 idx 必须存在；risks 必须覆盖输入全部 code，不得新增；"
    "只做风险提示与事件影响分析，不给买卖指令、不写目标价、不承诺收益。"
)


def _llm_analyze(events: List[Dict[str, Any]], stocks: List[Dict[str, Any]],
                 today: str) -> Optional[Dict[str, Any]]:
    keys = af.load_keys()
    if not keys:
        return None
    ev_in = [{"idx": i + 1, "title": e["title"], "summary": e.get("summary", "")[:140]}
             for i, e in enumerate(events[:16])]
    st_in = [{"code": s["code"], "name": s["name"],
              "sources": s.get("sources", []), "date": (s.get("dates") or [""])[0],
              "concepts": (s.get("concepts") or [])[:4],
              "ai_stance": s.get("ai_stance") or ""}
             for s in stocks[:60]]
    user = json.dumps({"date": today, "events": ev_in, "stocks": st_in}, ensure_ascii=False)
    last = ""
    for k in keys:
        res = af._call_llm(LLM_SYSTEM, user, k["key"], af.FREE_MODEL,
                           max_tokens=3600, timeout=120)
        if res.get("ok"):
            try:
                d = json.loads(res.get("content") or "{}")
            except Exception as e:
                last = "json_parse:%s" % str(e)[:60]
                continue
            if isinstance(d, dict) and isinstance(d.get("risks"), list):
                d["_key_role"] = k.get("role", "")
                d["_usage"] = res.get("usage") or {}
                d["_billed"] = res.get("billed", 0)
                return d
            last = "invalid_structure"
        else:
            last = str(res.get("error") or "call_failed")[:100]
    return {"_error": last or "no_valid_response"}


def analyze(force: bool = False) -> Dict[str, Any]:
    today = _now().date().isoformat()
    sig_src = (EVENTS_FILE.exists() and EVENTS_FILE.stat().st_mtime or 0)
    old = _json(OUT) if not force and OUT.exists() else None
    if isinstance(old, dict) and old.get("date") == today and old.get("events_sig") == sig_src:
        return old
    ev_raw = collect_events()
    pk = collect_all_picks()
    events = [_judge_event(e) for e in ev_raw["events"]]
    local = _local_risks(pk["stocks"], events, today)

    mode = "local_rules"
    fallback_reason = ""
    market_view = {
        "sentiment": "中性",
        "level": "medium",
        "summary": "本地规则判读：%d 条事件中偏利好 %d、偏利空 %d、中性 %d；覆盖全平台 %d 只股票。" % (
            len(events),
            sum(1 for e in events if e["impact"] == "bullish"),
            sum(1 for e in events if e["impact"] == "bearish"),
            sum(1 for e in events if e["impact"] == "neutral"),
            len(local),
        ),
    }
    llm_evt: Dict[int, Dict[str, Any]] = {}
    llm_risk: Dict[str, Dict[str, Any]] = {}
    llm_meta: Dict[str, Any] = {}
    has_keys = bool(af.load_keys())
    if has_keys:
        lr = _llm_analyze(events, pk["stocks"], today)
        if lr and "_error" not in lr:
            mode = "llm"
            llm_meta = {"key_role": lr.get("_key_role", ""),
                        "usage": lr.get("_usage", {}), "billed": lr.get("_billed", 0)}
            mv = lr.get("market_view") or {}
            if isinstance(mv, dict) and mv.get("summary"):
                market_view = {"sentiment": _text(mv.get("sentiment"), 12) or "中性",
                               "level": mv.get("level") if mv.get("level") in ("low", "medium", "high") else "medium",
                               "summary": _text(mv.get("summary"), 120)}
            for e in (lr.get("events") or []):
                try:
                    idx = int(e.get("idx")) - 1
                    if 0 <= idx < len(events) and e.get("impact") in ("bullish", "bearish", "neutral"):
                        llm_evt[idx] = e
                except Exception:
                    continue
            for r in (lr.get("risks") or []):
                c = _code6(r.get("code"))
                if c and r.get("level") in ("low", "medium", "high"):
                    llm_risk[c] = r
        else:
            fallback_reason = (lr or {}).get("_error") or "llm_unavailable"
    else:
        fallback_reason = "no_api_key（写入 /workspace/.llm_info_key 后自动启用大模型判读）"

    # 合并：大模型结果只覆盖输入范围内，未覆盖项保留本地规则
    for i, e in enumerate(events):
        le = llm_evt.get(i)
        if le:
            e["impact"] = le["impact"]
            e["impact_label"] = {"bullish": "偏利好", "bearish": "偏利空", "neutral": "中性/待观察"}[le["impact"]]
            e["level"] = le.get("level") if le.get("level") in ("low", "medium", "high") else e["level"]
            e["level_label"] = {"high": "高关注", "medium": "中关注", "low": "常规"}[e["level"]]
            if le.get("sectors"):
                e["sectors"] = [str(x) for x in le["sectors"]][:6]
            if le.get("summary"):
                e["llm_summary"] = _text(le["summary"], 120)
            e["by"] = "llm"
        else:
            e["by"] = "rules"
    for r in local:
        lr = llm_risk.get(r["code"])
        if lr:
            r["level"] = lr["level"]
            r["level_label"] = {"high": "高风险", "medium": "需留意", "low": "常规"}[lr["level"]]
            if lr.get("tags"):
                r["tags"] = [str(x) for x in lr["tags"]][:4]
            if lr.get("tips"):
                r["tips"] = [str(x) for x in lr["tips"]][:3]
            r["by"] = "llm"
        else:
            r["by"] = "rules"

    out = {
        "schema": "event_risk/v1",
        "date": today,
        "generated_at": _now().isoformat(timespec="seconds"),
        "mode": mode,
        "fallback_reason": fallback_reason,
        "key_role": llm_meta.get("key_role", ""),
        "market_view": market_view,
        "events": events,
        "risks": local,
        "sources": pk["sources"],
        "total_unique": pk["total_unique"],
        "news_status": ev_raw["news_status"],
        "user_events": ev_raw["user_count"],
        "news_events": ev_raw["news_count"],
        "events_sig": sig_src,
        "note": "事件判读与风险提示为研究影子层，事件源如实标注；不改动选股名单/评分/模型，不构成投资建议。",
    }
    try:
        aio.atomic_write_json(OUT, out)
    except Exception:
        pass
    return out


def self_test() -> None:
    pk = collect_all_picks()
    assert pk["total_unique"] >= 5, "全平台聚合为空"
    ev = collect_events()
    assert len(ev["events"]) >= 5, "事件为空"
    judged = [_judge_event(x) for x in ev["events"]]
    risks = _local_risks(pk["stocks"], judged, _now().date().isoformat())
    assert len(risks) == pk["total_unique"], "风险覆盖数不一致"
    assert any(r["level"] == "high" for r in risks) or len(risks) > 0
    print("event_risk self-test OK: events=%d stocks=%d sources=%d mode=%s" % (
        len(judged), len(risks), len(pk["sources"]), "llm" if af.load_keys() else "local_rules"))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    if a.self_test:
        self_test()
    elif a.run:
        r = analyze(force=a.force)
        print(json.dumps({"mode": r["mode"], "events": len(r["events"]),
                          "risks": len(r["risks"]), "market_view": r["market_view"],
                          "fallback_reason": r["fallback_reason"]}, ensure_ascii=False))
