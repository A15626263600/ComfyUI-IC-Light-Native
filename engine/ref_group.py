# -*- coding: utf-8 -*-
"""
参考组（影子层）：主组同池名单 × 近日命中弱规律 → 每日盘后自动选出 → 隔天主口径核验

边界（不造假、不改主模型）：
  1) 主组「每日五股」四因子等权 25%×4、排序、权重一律不动；参考组只取主组同一批名单
     （同池，不新增、不补位、不替换），叠加近 7 期 35 只命中样本的 5 项弱规律：
       量比≥3.5 / 振幅≤12.5% / 波动≤5.3 / T日涨幅≤4.5% / 主板，每项 +1；
     可判定项 ≥3 且匹配 ≥3 才入组，最多 3 只，按「匹配分 → 主组评分」排序。
  2) 每个交易日收盘（15:00）后自动生成当日名单并写入 snapshot/data/ref_group_log.json；
     目标交易日按主口径 next_open_to_close_up（次日开盘买→次日收盘，剔次日一字板）逐只核验。
     上游主组夜间重算时，未核验期次的选择随主组刷新（仅限目标日开盘前），目标日开始后冻结。
  3) 核验只认真实数据：优先沿用主组已回填的主口径结果（同一批真实 open/close），
     缺失时在目标日收盘后用腾讯实时 OHLC 按同一口径核算；缺数据只标 pending/legacy，
     绝不补造、不用旧收盘口径冒充。
  4) 幂等 + 原子写；文件在版本目录之外，不触碰 manifest 哈希门禁与双副本一致性。
"""
import datetime as _dt
import hashlib
import json
import os
import threading
import time
from typing import Any, Dict, List, Optional

from engine import daily_cycle as dc
from engine import ref_kline as rk
from engine import atomic_io as aio

DATA_DIR = dc.DATA_DIR
SNAP_DIR = os.path.dirname(DATA_DIR)
OUT = os.path.join(DATA_DIR, "ref_group_log.json")
# 平台第二副本（备份镜像）+ sha256 清单；云盘导出目录（工作区可见，每日一份）
BACKUP_DIR = os.path.join(SNAP_DIR, "backup", "ref_group")
BACKUP_OUT = os.path.join(BACKUP_DIR, "ref_group_log.json")
BACKUP_MAN = os.path.join(BACKUP_DIR, "manifest.json")
CLOUD_DIR = os.environ.get("REF_CLOUD_BACKUP_DIR", "/workspace/参考组云盘备份")
CLOUD_LATEST = os.path.join(CLOUD_DIR, "ref_group_log_latest.json")
CLOUD_MAN = os.path.join(CLOUD_DIR, "manifest.json")

# v3：动态命中基因 × 8 候选池选 5；V3_EFFECTIVE_BASE 之前的已留痕期次保持原 v2 规则与名单不改写
RULE_VERSION = "ref-2026-12-23-gene8b"
LEGACY_RULE_VERSION = "ref-2026-12-23"
V3_EFFECTIVE_BASE = "2026-12-23"
FIT_END = "2026-12-22"          # 旧口径拟合样本分界（仅用于旧期对照）
POOL_MAX = 8
MAX_PICK = 5
MAX_NUM_GENES = 6
MAX_CONCEPT_GENES = 2
MIN_TRAIN_FOR_RULES = 12
PATTERN_KEEP = 30               # 逐日短期规律分析最多保留条数

GENE_SPECS = [
    # key, label, unit, display_mult, decimals
    ("mom5", "5日涨幅", "%", 1.0, 1),
    ("mom20", "20日涨幅", "%", 1.0, 1),
    ("vr", "量比", "", 1.0, 2),
    ("amp", "振幅", "%", 1.0, 1),
    ("vola", "波动", "", 1.0, 2),
    ("pos20", "20日位置", "%", 100.0, 0),
    ("base_pct", "T日涨幅", "%", 1.0, 1),
    ("turnover", "换手", "%", 1.0, 1),
    ("clv", "收盘位置", "%", 100.0, 0),
    ("ret3", "3日涨幅", "%", 1.0, 1),
    ("vol_trend", "5/20量比", "", 1.0, 2),
    ("amp5", "5日均振幅", "%", 1.0, 1),
    ("gap_open", "开盘缺口", "%", 1.0, 1),
    ("score", "四因子分", "", 1.0, 3),
]

RULES: List[Dict[str, str]] = [
    {"k": "vr", "t": "量比≥3.5", "tip": "命中中位 4.29 vs 未中 2.99"},
    {"k": "amp", "t": "振幅≤12.5%", "tip": "命中中位 11.3% vs 未中 13.2%；旧期次无 amp 因子时记「不可判」"},
    {"k": "vola", "t": "波动≤5.3", "tip": "命中中位 4.66 vs 未中 5.13"},
    {"k": "base_pct", "t": "T日涨幅≤4.5%", "tip": "命中中位 3.1% vs 未中 5.6%"},
    {"k": "board", "t": "主板", "tip": "命中 14/17 为主板；小样本、弱线索"},
]

_TICK = {"t": 0.0}


def _num(v: Any) -> Optional[float]:
    try:
        f = float(v)
        return f if f == f and abs(f) != float("inf") else None
    except Exception:
        return None


def eval_pick(p: Dict[str, Any]) -> Dict[str, Any]:
    """逐项判定 5 条弱规律：ok=True/False/None(不可判)；可判定 ≥3 且匹配 ≥3 才入组。"""
    f = p.get("factors") or {}
    hit = 0
    avail = 0
    items: List[Dict[str, Any]] = []
    for r in RULES:
        k = r["k"]
        ok: Optional[bool] = None
        if k == "board":
            ok = (p.get("board") == "主板")
        elif k == "vr":
            v = _num(f.get("vr"))
            ok = (v >= 3.5) if v is not None else None
        elif k == "amp":
            v = _num(f.get("amp"))
            ok = (v <= 12.5) if v is not None else None
        elif k == "vola":
            v = _num(f.get("vola"))
            ok = (v <= 5.3) if v is not None else None
        elif k == "base_pct":
            v = _num(p.get("base_pct"))
            ok = (v <= 4.5) if v is not None else None
        if ok is None:
            items.append({"k": k, "t": r["t"], "tip": r["tip"], "ok": None})
        else:
            avail += 1
            hit += 1 if ok else 0
            items.append({"k": k, "t": r["t"], "tip": r["tip"], "ok": bool(ok)})
    return {"hit": hit, "avail": avail, "items": items,
            "eligible": bool(avail >= 3 and hit >= 3)}


def _factor_snapshot(p: Dict[str, Any]) -> Dict[str, Any]:
    """入组/未入组都留档的因子快照：原始因子值 + 因子分位 + 主组评分。"""
    f = p.get("factors") or {}
    fs = p.get("factor_scores") or {}
    return {
        "mom5": _num(f.get("mom5")), "mom20": _num(f.get("mom20")),
        "vr": _num(f.get("vr")), "amp": _num(f.get("amp")),
        "vola": _num(f.get("vola")), "pos20": _num(f.get("pos20")),
        "nmc": _num(f.get("nmc")), "turnover": _num(p.get("turnover")),
        "base_pct": _num(p.get("base_pct")), "board": p.get("board"),
        "factor_scores": {k: _num(v) for k, v in fs.items()},
        "score": _num(p.get("score")), "score_raw": _num(p.get("score_raw")),
        "prob": _num(p.get("prob")), "prob_calibrated": _num(p.get("prob_calibrated")),
    }


def build_variant(picks: List[Dict[str, Any]]) -> Dict[str, Any]:
    """同一批主组名单内按「匹配分 → 主组评分」取最多 3 只；不新增、不补位。"""
    rows: List[Dict[str, Any]] = []
    for p in picks or []:
        if not isinstance(p, dict):
            continue
        q = dict(p)
        q["match"] = eval_pick(p)
        # 规则版本 + 阈值 + 逐项判定 + 因子快照：落盘可复核「为什么入组/未入组」
        q["rule_hits"] = {
            "rule_version": RULE_VERSION,
            "thresholds": {"vr_min": 3.5, "amp_max": 12.5, "vola_max": 5.3,
                           "base_pct_max": 4.5, "board": "主板"},
            "hit": q["match"]["hit"], "avail": q["match"]["avail"],
            "eligible": q["match"]["eligible"],
            "items": [{"k": it["k"], "ok": it["ok"]} for it in q["match"]["items"]],
        }
        q["factors_snapshot"] = _factor_snapshot(p)
        rows.append(q)
    rows.sort(key=lambda x: (-x["match"]["hit"], -(_num(x.get("score")) or 0.0)))
    sel: List[Dict[str, Any]] = []
    rest: List[Dict[str, Any]] = []
    for r in rows:
        if r["match"]["eligible"] and len(sel) < MAX_PICK:
            sel.append(r)
        else:
            # 未入组保留匹配判定 + 规则逐项 + 因子快照（体积小、可回测）
            rest.append({"code": r.get("code"), "name": r.get("name"), "board": r.get("board"),
                         "match": {"hit": r["match"]["hit"], "avail": r["match"]["avail"],
                                   "eligible": r["match"]["eligible"],
                                   "items": [{"k": it["k"], "ok": it["ok"]} for it in r["match"]["items"]]},
                         "rule_hits": r.get("rule_hits"),
                         "factors_snapshot": r.get("factors_snapshot")})
    return {"pool_size": len(rows), "picks": sel, "rest": rest,
            "rule_version": RULE_VERSION}


def _summ(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    valid = [r for r in rows if r.get("ret_la") is not None]
    hit = sum(1 for r in valid if r.get("hit") or r.get("up_la"))
    return {
        "n": len(valid),
        "hit": hit,
        "hit_rate": round(hit / len(valid), 4) if valid else None,
        "avg_return_la": round(sum(float(r["ret_la"]) for r in valid) / len(valid), 4) if valid else None,
        "excluded_yiziban": sum(1 for r in rows if r.get("excluded_yiziban")),
    }


def outcome_from_top5(picks: List[Dict[str, Any]], oc: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """沿用主组已回填的主口径结果（同一批真实 open/close），只取参考组那几只。"""
    if not isinstance(oc, dict) or not oc:
        return None
    res = oc.get("picks_result") or []
    by = {str(r.get("code")): r for r in res if isinstance(r, dict)}
    rows: List[Dict[str, Any]] = []
    for p in picks:
        r = by.get(str(p.get("code")))
        if not r or r.get("ret_la") is None:
            continue
        rows.append({
            "code": p.get("code"), "name": p.get("name"),
            "base_close": r.get("base_close"), "entry_open": r.get("entry_open"),
            "target_close": r.get("target_close"),
            "ret_la": r.get("ret_la"), "up_la": bool(r.get("up_la")),
            "hit": bool(r.get("up_la")),
            "ret_old": r.get("ret"), "excluded_yiziban": bool(r.get("is_oneword")),
            "factors_snapshot": p.get("factors_snapshot"),
            "rule_hits": p.get("rule_hits"),
            "source": "top5_outcome",
        })
    if not rows:
        return {"status": "legacy_unverified", "source": "top5_outcome",
                "verified_at": oc.get("verified_at"), "rows": [], "summary": _summ([]),
                "note": "该期主组结论仅有旧收盘口径（无次日开盘价），不纳入主口径统计，也不补造。"}
    return {"status": "ok", "objective": "next_open_to_close_up", "source": "top5_outcome",
            "verified_at": oc.get("verified_at"), "rows": rows, "summary": _summ(rows)}


def outcome_from_quotes(picks: List[Dict[str, Any]], target_date: str, now) -> Optional[Dict[str, Any]]:
    """目标日收盘后（15:05 起）用腾讯真实 OHLC 按主口径核算；行情日期不符不认。"""
    if not picks:
        return None
    if now.date().isoformat() != target_date:
        return None
    if now.hour * 60 + now.minute < 15 * 60 + 5:
        return None
    td = target_date.replace("-", "")
    qs = dc.fetch_quotes([p.get("symbol") or p.get("code") for p in picks])
    rows: List[Dict[str, Any]] = []
    for p in picks:
        q = qs.get(dc.norm_symbol(p.get("symbol") or p.get("code")))
        if not q:
            continue
        if str(q.get("quote_time") or "")[:8] != td:
            continue
        it = dc.verify_item(p, q)
        if it.get("status") == "missing_quote":
            continue
        rows.append({
            "code": p.get("code"), "name": p.get("name"),
            "open": it.get("open"), "close": it.get("close"), "prev_close": it.get("prev_close"),
            "entry_open": it.get("open"), "target_close": it.get("close"),
            "base_close": it.get("base_close"),
            "ret_la": it.get("ret_la"), "up_la": bool(it.get("hit")), "hit": bool(it.get("hit")),
            "ret_old": it.get("ret_old"),
            "excluded_yiziban": bool(it.get("excluded_yiziban")),
            "factors_snapshot": p.get("factors_snapshot"),
            "rule_hits": p.get("rule_hits"),
            "quote_time": it.get("quote_time"), "source": "tencent_quote",
        })
    if not rows:
        return None
    return {"status": "ok", "objective": "next_open_to_close_up", "source": "tencent_quote",
            "verified_at": now.isoformat(timespec="seconds"), "rows": rows, "summary": _summ(rows)}


def _stats(entries: List[Dict[str, Any]], preds: List[Dict[str, Any]]) -> Dict[str, Any]:
    """拟合样本 / 前瞻影子分开统计；主组全样本作对照（只用主口径）。"""
    by_date = {str(p.get("base_date")): p for p in preds}
    out: Dict[str, Any] = {
        "fit_end": FIT_END,
        "note": "fit=拟合样本（基准日≤fit_end，样本内拟合）、fwd=前瞻影子（基准日>fit_end，逐日记录）；只作影子观察。",
    }
    for vk, oc_key in (("allA", "outcome"), ("main_board", "outcome_main")):
        acc = {k: {"n": 0, "hit": 0, "sum": 0.0}
               for k in ("fit", "fwd", "base_fit", "base_fwd")}
        for e in entries:
            bd = str(e.get("base_date") or "")
            bucket = "fwd" if bd > FIT_END else "fit"
            oc = (e.get("outcome") or {}).get(vk) or {}
            if oc.get("status") == "ok":
                for r in oc.get("rows") or []:
                    if r.get("ret_la") is None:
                        continue
                    acc[bucket]["n"] += 1
                    acc[bucket]["hit"] += 1 if (r.get("hit") or r.get("up_la")) else 0
                    acc[bucket]["sum"] += float(r.get("ret_la") or 0)
            p = by_date.get(bd)
            if not p:
                continue
            for r in ((p.get(oc_key) or {}).get("picks_result") or []):
                if r.get("ret_la") is None:
                    continue
                b2 = "base_fwd" if bd > FIT_END else "base_fit"
                acc[b2]["n"] += 1
                acc[b2]["hit"] += 1 if r.get("up_la") else 0
                acc[b2]["sum"] += float(r.get("ret_la") or 0)

        def pack(a: Dict[str, Any]) -> Dict[str, Any]:
            n = a["n"]
            return {"n": n, "hit": a["hit"],
                    "hit_rate": round(a["hit"] / n, 4) if n else None,
                    "avg_return_la": round(a["sum"] / n, 4) if n else None}

        out[vk] = {k: pack(acc[k]) for k in acc}
    return out


# ---------------------------------------------------------------------------
# 短期规律：每日回填后自动重算（滚动窗口），只观察、不自动改规则/权重/排序
# ---------------------------------------------------------------------------
PAT_FIELDS = [
    # key, label, op, current_threshold, grid, higher_is_better, unit
    ("vr", "量比", ">=", 3.5, [2.0, 2.5, 3.0, 3.5, 4.0, 4.5, 5.0, 6.0], True, ""),
    ("amp", "振幅", "<=", 12.5, [9.0, 10.0, 11.0, 12.0, 12.5, 13.0, 14.0, 16.0], False, "%"),
    ("vola", "波动", "<=", 5.3, [4.0, 4.5, 5.0, 5.3, 5.5, 6.0, 6.5], False, ""),
    ("base_pct", "T日涨幅", "<=", 4.5, [2.0, 3.0, 4.0, 4.5, 5.0, 6.0, 7.0], False, "%"),
]


def _med(vals: List[float]) -> Optional[float]:
    if not vals:
        return None
    x = sorted(vals)
    n = len(x)
    return x[n // 2] if n % 2 else (x[n // 2 - 1] + x[n // 2]) / 2.0


def _mean(vals: List[float]) -> Optional[float]:
    return round(sum(vals) / len(vals), 3) if vals else None


def _auc(hits: List[float], misses: List[float]) -> Optional[float]:
    """命中组 > 未命中组的成对概率（0.5=无区分）；方向已在调用处对齐。"""
    if not hits or not misses:
        return None
    win = 0.0
    for a in hits:
        for b in misses:
            if a > b:
                win += 1.0
            elif a == b:
                win += 0.5
    return round(win / (len(hits) * len(misses)), 3)


def _cond_eval(rows: List[Dict[str, Any]], key: str, op: str, th: float) -> Optional[Dict[str, Any]]:
    ok = []
    for r in rows:
        v = r.get(key)
        if v is None:
            continue
        if (v >= th) if op == ">=" else (v <= th):
            ok.append(r)
    if not ok:
        return None
    h = sum(1 for r in ok if r["hit"])
    return {"n": len(ok), "hr": round(h / len(ok), 3),
            "avg": round(sum(r["ret_la"] for r in ok) / len(ok), 3)}


def _rolling_rows(preds: List[Dict[str, Any]], entries: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """主组全A名单的真实回填样本（用于估计弱规律；参考组单独做对照）。"""
    ref_codes: Dict[str, set] = {}
    for e in entries:
        v = ((e.get("variants") or {}).get("allA") or {}).get("picks") or []
        ref_codes[str(e.get("id"))] = {str(x.get("code")) for x in v}
    rows: List[Dict[str, Any]] = []
    for p in preds:
        oc = p.get("outcome") or {}
        res = oc.get("picks_result") or []
        picks = p.get("picks") or []
        if not res or not picks:
            continue
        pid = str(p.get("id"))
        for i, x in enumerate(picks):
            r = res[i] if i < len(res) else None
            if not isinstance(r, dict) or r.get("ret_la") is None:
                continue
            f = x.get("factors") or {}
            rows.append({
                "id": pid, "base_date": str(p.get("base_date") or ""), "code": str(x.get("code")),
                "name": x.get("name"), "board": x.get("board"),
                "vr": _num(f.get("vr")), "amp": _num(f.get("amp")), "vola": _num(f.get("vola")),
                "base_pct": _num(x.get("base_pct")), "mom5": _num(f.get("mom5")),
                "mom20": _num(f.get("mom20")), "turnover": _num(x.get("turnover")),
                "ret_la": _num(r.get("ret_la")), "hit": bool(r.get("up_la")),
                "ref": str(x.get("code")) in ref_codes.get(pid, set()),
                "row": x,
            })
    return rows


def analyze_patterns(entries: List[Dict[str, Any]], preds: List[Dict[str, Any]],
                     as_of: str, window_days: int = 30) -> Optional[Dict[str, Any]]:
    """每日回填后自动分析短期规律：滚动窗口内逐因子命中/未中位数、AUC、现行阈值命中率与候选阈值。"""
    all_rows = _rolling_rows(preds, entries)
    if not all_rows:
        return None
    last = max(r["base_date"] for r in all_rows)
    try:
        from_d = (_dt.date.fromisoformat(last) - _dt.timedelta(days=window_days)).isoformat()
    except Exception:
        from_d = "0000-00-00"
    rows = [r for r in all_rows if r["base_date"] >= from_d]
    n = len(rows)
    base_hr = sum(1 for r in rows if r["hit"]) / n if n else None
    base_avg = sum(r["ret_la"] for r in rows) / n if n else None
    periods = len({r["base_date"] for r in rows})
    factors: Dict[str, Any] = {}

    for key, label, op, cur_th, grid, higher, unit in PAT_FIELDS:
        hv = [r[key] for r in rows if r["hit"] and r[key] is not None]
        mv = [r[key] for r in rows if (not r["hit"]) and r[key] is not None]
        orient = 1.0 if higher else -1.0
        auc = _auc([orient * v for v in hv], [orient * v for v in mv])
        cur = _cond_eval(rows, key, op, cur_th)
        best = None
        for th in grid:
            ev = _cond_eval(rows, key, op, th)
            if not ev or ev["n"] < max(4, int(0.2 * max(n, 1))):
                continue
            if best is None or ev["hr"] > best["hr"] or (ev["hr"] == best["hr"] and abs(th - cur_th) < abs(best["th"] - cur_th)):
                best = dict(ev, th=th)
        cur_hr = cur["hr"] if cur else None
        if cur_hr is None or base_hr is None:
            signal = "不可判"
        elif cur_hr >= base_hr + 0.05:
            signal = "一致"
        elif cur_hr <= base_hr - 0.05:
            signal = "反向"
        else:
            signal = "中性"
        drift = bool(best and cur and best["th"] != cur_th and best["hr"] >= cur["hr"] + 0.08)
        factors[key] = {
            "label": label, "unit": unit, "current": op + str(cur_th),
            "n_hit": len(hv), "n_miss": len(mv),
            "hit_med": round(_med(hv), 3) if hv else None, "miss_med": round(_med(mv), 3) if mv else None,
            "hit_mean": _mean(hv), "miss_mean": _mean(mv), "auc": auc,
            "cur_n": cur["n"] if cur else 0, "cur_hr": cur_hr, "cur_avg": cur["avg"] if cur else None,
            "signal": signal,
            "best_th": best["th"] if best else None, "best_n": best["n"] if best else None,
            "best_hr": best["hr"] if best else None, "drift": drift,
        }

    # 主板 vs 非主板
    mb = [r for r in rows if r.get("board") == "主板"]
    nb = [r for r in rows if r.get("board") != "主板"]
    mb_hr = round(sum(1 for r in mb if r["hit"]) / len(mb), 3) if mb else None
    nb_hr = round(sum(1 for r in nb if r["hit"]) / len(nb), 3) if nb else None
    b_sig = ("不可判" if mb_hr is None or nb_hr is None or base_hr is None else
             "一致" if mb_hr >= max(base_hr, nb_hr) + 0.05 else
             "反向" if mb_hr <= min(base_hr, nb_hr) - 0.05 else "中性")
    factors["board"] = {
        "label": "主板", "unit": "", "current": "主板",
        "n_hit": len(mb), "n_miss": len(nb),
        "hit_med": None, "miss_med": None, "hit_mean": None, "miss_mean": None,
        "main_hr": mb_hr, "other_hr": nb_hr, "auc": None,
        "cur_n": len(mb), "cur_hr": mb_hr, "cur_avg": None,
        "signal": b_sig, "best_th": None, "best_n": None, "best_hr": None,
        "drift": bool(mb_hr is not None and nb_hr is not None and nb_hr >= mb_hr + 0.08),
    }

    # 5 条现行规律：满足 vs 不满足的真实命中率/均收益（样本内回看，非前瞻）
    rules_out: List[Dict[str, Any]] = []
    for r in RULES:
        ok_rows, no_rows = [], []
        for row in rows:
            ev = eval_pick(row["row"])
            it = next((x for x in ev["items"] if x["k"] == r["k"]), None)
            if not it or it.get("ok") is None:
                continue
            (ok_rows if it["ok"] else no_rows).append(row)
        ok_hr = round(sum(1 for x in ok_rows if x["hit"]) / len(ok_rows), 3) if ok_rows else None
        no_hr = round(sum(1 for x in no_rows if x["hit"]) / len(no_rows), 3) if no_rows else None
        rules_out.append({
            "k": r["k"], "label": r["t"],
            "ok_n": len(ok_rows), "ok_hr": ok_hr,
            "ok_avg": round(sum(x["ret_la"] for x in ok_rows) / len(ok_rows), 3) if ok_rows else None,
            "no_n": len(no_rows), "no_hr": no_hr,
            "no_avg": round(sum(x["ret_la"] for x in no_rows) / len(no_rows), 3) if no_rows else None,
            "lift": round(ok_hr - no_hr, 3) if (ok_hr is not None and no_hr is not None) else None,
        })

    # 参考组 vs 主组（同一窗口，主口径）
    rn = rh = 0
    rsum = 0.0
    for e in entries:
        if not (str(e.get("base_date") or "") >= from_d):
            continue
        oc = (e.get("outcome") or {}).get("allA") or {}
        for r in oc.get("rows") or []:
            if r.get("ret_la") is None:
                continue
            rn += 1
            rh += 1 if (r.get("hit") or r.get("up_la")) else 0
            rsum += float(r.get("ret_la") or 0)
    bn = sum(1 for r in rows if not r["ref"])
    bh = sum(1 for r in rows if (not r["ref"]) and r["hit"])
    bavg = sum(r["ret_la"] for r in rows if not r["ref"]) / bn if bn else None
    ref_vs_base = {
        "ref_n": rn, "ref_hit_rate": round(rh / rn, 3) if rn else None,
        "ref_avg": round(rsum / rn, 3) if rn else None,
        "base_n": bn, "base_hit_rate": round(bh / bn, 3) if bn else None,
        "base_avg": round(bavg, 3) if bavg is not None else None,
    }

    rev = [f["label"] for k, f in factors.items() if f["signal"] == "反向"]
    drf = [f["label"] for k, f in factors.items() if f.get("drift")]
    if n < 10:
        verdict = "主五股回填样本不足（n=%d），单因子漂移观察仅记录；参考组基因模型按期独立学习" % n
    elif rev:
        verdict = "主五股近期 %d 项单因子方向反向（%s）；参考组动态基因按最新到期样本重估" % (len(rev), "、".join(rev))
    elif drf:
        verdict = "主五股 %d 项单因子分位阈值有漂移迹象（%s）；供基因模型权重参考" % (len(drf), "、".join(drf))
    else:
        verdict = "主五股单因子方向与近期回填基本一致；参考组基因权重仍按每期时点样本自动学习"

    sig_src = json.dumps([[r["id"], r["base_date"], r["code"], r["hit"], r["ret_la"]] for r in rows],
                         ensure_ascii=False, sort_keys=True)
    return {
        "as_of": as_of,
        "window_days": window_days,
        "from": from_d, "to": last, "periods": periods, "n": n,
        "overall_hit_rate": round(base_hr, 3) if base_hr is not None else None,
        "overall_avg_return_la": round(base_avg, 3) if base_avg is not None else None,
        "factors": factors,
        "rules": rules_out,
        "ref_vs_base": ref_vs_base,
        "verdict": verdict,
        "note": "主五股单因子漂移观察（滚动 %d 天、主口径、上游台账因子）；参考组自身的活跃基因规则见上方「动态命中基因」。不构成投资建议。" % window_days,
        "data_sig": hashlib.sha1(sig_src.encode("utf-8")).hexdigest()[:12],
    }


# ---------------------------------------------------------------------------
# 双备份：平台工作镜像 × 备份镜像 × 云盘导出（逐文件 sha256 清单）
# ---------------------------------------------------------------------------
def _file_sha(p: str) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


# M-22：全局可重入锁串行化 ensure（后台 tick / 自检 / 并发请求同进程内互斥）
_ENSURE_LOCK = threading.RLock()


def _atomic_write(path: str, data: bytes) -> None:
    """唯一临时名原子写（M-22：统一走 engine.atomic_io，消除固定 .tmp 竞态）。"""
    aio.atomic_write(path, data)


def _backup(payload: bytes, obj: Dict[str, Any]) -> Dict[str, Any]:
    """同一份字节写三处：工作镜像 / 平台备份镜像 / 云盘导出目录 + sha256 清单。"""
    sha = hashlib.sha256(payload).hexdigest()
    now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).isoformat(timespec="seconds")
    info: Dict[str, Any] = {"sha256": sha, "size": len(payload), "backed_up_at": now, "cloud": False}
    try:
        if os.path.abspath(BACKUP_OUT) != os.path.abspath(OUT):
            _atomic_write(BACKUP_OUT, payload)
        man = {
            "schema": "ref_group_backup/v1", "file": "ref_group_log.json",
            "sha256": sha, "size": len(payload),
            "updated_at": obj.get("updated_at"), "backed_up_at": now,
            "entries": len(obj.get("entries") or []), "rule_version": obj.get("rule_version"),
            "copies": ["snapshot/data/ref_group_log.json", "snapshot/backup/ref_group/ref_group_log.json"],
            "note": "平台双副本逐字节一致；sha256 为 ref_group_log.json 全文摘要，与 manifest 同步更新。",
        }
        _atomic_write(BACKUP_MAN, json.dumps(man, ensure_ascii=False, indent=2).encode("utf-8"))
    except Exception:
        pass
    try:
        d = ((obj.get("entries") or [{}])[-1].get("base_date") or obj.get("updated_at") or "")[:10] or "latest"
        _atomic_write(CLOUD_LATEST, payload)
        _atomic_write(os.path.join(CLOUD_DIR, "ref_group_log_%s.json" % d), payload)
        cman = {
            "schema": "ref_group_cloud_backup/v1", "latest": "ref_group_log_latest.json",
            "dated": "ref_group_log_%s.json" % d,
            "sha256": sha, "size": len(payload), "updated_at": obj.get("updated_at"),
            "backed_up_at": now, "entries": len(obj.get("entries") or []),
            "note": "云盘备份包（与平台两份逐字节一致），每日回填后自动刷新。",
        }
        _atomic_write(CLOUD_MAN, json.dumps(cman, ensure_ascii=False, indent=2).encode("utf-8"))
        info["cloud"] = True
    except Exception:
        pass
    return info


def backup_status() -> Dict[str, Any]:
    """平台双副本 + 云盘导出 的 sha256 校验（缺失/不一致如实标注）。"""
    res: Dict[str, Any] = {"status": "missing", "copies": [], "checked_at":
                           _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).isoformat(timespec="seconds")}
    if not os.path.isfile(OUT):
        res["note"] = "派生日志尚未生成"
        return res
    h_primary = _file_sha(OUT)
    h_backup = _file_sha(BACKUP_OUT) if os.path.isfile(BACKUP_OUT) else None
    h_cloud = _file_sha(CLOUD_LATEST) if os.path.isfile(CLOUD_LATEST) else None
    man = {}
    if os.path.isfile(BACKUP_MAN):
        try:
            man = json.loads(open(BACKUP_MAN, encoding="utf-8").read())
        except Exception:
            man = {}
    copies = [{"role": "platform_work", "file": "snapshot/data/ref_group_log.json", "exists": True, "sha256": h_primary},
              {"role": "platform_backup", "file": "snapshot/backup/ref_group/ref_group_log.json",
               "exists": h_backup is not None, "sha256": h_backup},
              {"role": "cloud_drive", "file": "参考组云盘备份/ref_group_log_latest.json",
               "exists": h_cloud is not None, "sha256": h_cloud}]
    ok_platform = (h_backup is not None and h_backup == h_primary and man.get("sha256") == h_primary)
    ok_cloud = (h_cloud is not None and h_cloud == h_primary)
    res.update({
        "primary_sha256": h_primary, "backup_sha256": h_backup, "cloud_sha256": h_cloud,
        "manifest_sha256": man.get("sha256"), "entries": man.get("entries"),
        "updated_at": man.get("updated_at"), "copies": copies,
        "platform_dual_verified": bool(ok_platform), "cloud_export_verified": bool(ok_cloud),
        "status": "ok" if (ok_platform and ok_cloud) else ("platform_only" if ok_platform else "mismatch"),
        "note": ("平台双副本 + 云盘导出逐字节 sha256 一致" if (ok_platform and ok_cloud) else
                 "平台双副本一致，云盘导出缺失/落后" if ok_platform else
                 "副本哈希不一致，以工作镜像为准并需重新落盘"),
    })
    return res


def load_log() -> Optional[Dict[str, Any]]:
    if not os.path.isfile(OUT):
        return None
    try:
        return json.loads(open(OUT, encoding="utf-8").read())
    except Exception:
        return None


def _write(obj: Dict[str, Any]) -> None:
    payload = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
    os.makedirs(DATA_DIR, exist_ok=True)
    _atomic_write(OUT, payload)
    _backup(payload, obj)


def _same(a: Any, b: Any) -> bool:
    try:
        return json.dumps(a, ensure_ascii=False, sort_keys=True) == \
               json.dumps(b, ensure_ascii=False, sort_keys=True)
    except Exception:
        return False


# ---------------------------------------------------------------------------
# v3 核心：8 候选池（主五股并集 + 同四因子扩展）× 时点已到期命中基因自动学习 → 每日 5 只
# ---------------------------------------------------------------------------
_CONCEPT_CACHE: Dict[str, Any] = {}
_NAME_CACHE: Dict[str, str] = {}


def _concept_maps() -> tuple:
    """返回 (code->[概念], code->名称)。概念归属来自本地概念库，属于静态标签（说明中披露）。"""
    if _CONCEPT_CACHE:
        return _CONCEPT_CACHE["c2cs"], _CONCEPT_CACHE["c2n"]
    base = os.path.dirname(SNAP_DIR)
    p = os.path.join(base, "data", "concept_enrich.json")
    c2cs, c2n = {}, {}
    try:
        d = json.loads(open(p, encoding="utf-8").read())
        for k, v in (d.get("concepts") or {}).items():
            if isinstance(v, list):
                c2cs[str(k)] = [str(x) for x in v if x][:20]
        for nm, cd in (d.get("name2code") or {}).items():
            cd = str(cd)
            if cd and cd not in c2n:
                c2n[cd] = str(nm)
    except Exception:
        pass
    _CONCEPT_CACHE["c2cs"], _CONCEPT_CACHE["c2n"] = c2cs, c2n
    return c2cs, c2n


def _names_for(syms: List[str]) -> Dict[str, str]:
    c2cs, c2n = _concept_maps()
    out: Dict[str, str] = {}
    miss: List[str] = []
    for s in syms:
        s = dc.norm_symbol(s)
        if s in _NAME_CACHE:
            out[s] = _NAME_CACHE[s]
        elif s[-6:] in c2n:
            out[s] = _NAME_CACHE[s] = c2n[s[-6:]]
        else:
            miss.append(s)
    if miss:
        qs = dc.fetch_quotes(miss, timeout=6.0)
        for s in miss:
            nm = (qs.get(s) or {}).get("name")
            if nm:
                out[s] = _NAME_CACHE[s] = nm
    return out


def _quant(vals: List[float], q: float) -> float:
    x = sorted(vals)
    if not x:
        return 0.0
    pos = (len(x) - 1) * q
    lo, hi = int(pos), min(int(pos) + 1, len(x) - 1)
    return x[lo] + (x[hi] - x[lo]) * (pos - lo)


def _cond_ok(v: Optional[float], op: str, th: float) -> Optional[bool]:
    if v is None:
        return None
    return bool(v >= th) if op == ">=" else bool(v <= th)


def _gene_label(spec, val: float, op: str) -> str:
    _k, label, unit, mult, dec = spec
    return "%s%s%.*f%s" % (label, op, dec, val * mult, unit)


def _gene_model_for_bd(bd: str) -> Dict[str, Any]:
    """按 bd 收盘时点重算全市场四因子分位与统一收盘因子（供训练与候选使用同一特征定义）。"""
    return rk.universe_scores(bd)


def _main_training_samples(preds: List[Dict[str, Any]], cutoff_bd: str, now: _dt.datetime) -> List[Dict[str, Any]]:
    """主五股（allA picks）已到期真实样本：target_date <= cutoff_bd 且收盘数据已可得（防未来函数）。"""
    today = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    can_use_today_close = hm >= 15 * 60 + 5
    cache = rk.load_cache() or {}
    ksyms = cache.get("symbols") or {}
    c2cs, _ = _concept_maps()
    out: List[Dict[str, Any]] = []
    for p in preds:
        bd, td = str(p.get("base_date") or ""), str(p.get("target_date") or "")
        if not bd or not td or td > cutoff_bd or bd > cutoff_bd:
            continue
        if td == today and not can_use_today_close:
            continue
        if td > today:
            continue
        u = _gene_model_for_bd(bd)
        by = {str(r.get("code")): r for r in ((p.get("outcome") or {}).get("picks_result") or [])
              if isinstance(r, dict) and r.get("code") is not None}
        for pk in (p.get("picks") or []):
            code = str(pk.get("code") or "")
            sym = dc.norm_symbol(pk.get("symbol") or code)
            r = by.get(code)
            src = "top5_outcome"
            ret, up = None, None
            if r and r.get("ret_la") is not None:
                ret, up = float(r["ret_la"]), bool(r.get("up_la"))
            else:
                kr = rk.outcome_at(sym, td)
                if kr and kr.get("ret_la") is not None:
                    ret, up = float(kr["ret_la"]), bool(kr["up_la"])
                    src = "kline_ohlc"
            if ret is None:
                continue  # 一字板剔除或缺真实 OHLC，绝不补造
            feat = dict(u.get(sym) or {})
            if not feat:
                f0 = pk.get("factors") or {}
                feat = {k: _num(f0.get(k)) for k in ("mom5", "mom20", "vr", "amp", "vola", "pos20")}
                feat.update({"base_pct": _num(pk.get("base_pct")), "turnover": _num(pk.get("turnover")),
                             "score": _num(pk.get("score")), "factor_scores": pk.get("factor_scores") or {}})
            out.append({
                "base_date": bd, "target_date": td, "code": code, "name": pk.get("name"),
                "board": pk.get("board"), "concepts": c2cs.get(code, []),
                "f": feat, "hit": bool(up), "ret_la": ret, "source": src,
            })
    out.sort(key=lambda r: (r["target_date"], r["base_date"], r["code"]))
    return out


def _learn_gene_model(rows: List[Dict[str, Any]], bd: str) -> Dict[str, Any]:
    """从时点已到期主五股样本自动提炼命中基因（阈值、方向、权重、概念基因），全部留档可复核。"""
    n = len(rows)
    hits = [r for r in rows if r["hit"]]
    base_hr = (len(hits) / n) if n else None
    base_avg = (sum(r["ret_la"] for r in rows) / n) if n else None
    t_min = min((r["target_date"] for r in rows), default=None)
    t_max = max((r["target_date"] for r in rows), default=None)
    b_min = min((r["base_date"] for r in rows), default=None)
    periods = len({r["base_date"] for r in rows})

    num_stats: List[Dict[str, Any]] = []
    cand_rules: List[Dict[str, Any]] = []
    for spec in GENE_SPECS:
        k, label = spec[0], spec[1]
        hv = [r["f"][k] for r in hits if r["f"].get(k) is not None]
        mv = [r["f"][k] for r in rows if (not r["hit"]) and r["f"].get(k) is not None]
        vals = [r["f"][k] for r in rows if r["f"].get(k) is not None]
        auc_hi = _auc(hv, mv)
        auc_lo = _auc([-x for x in hv], [-x for x in mv])
        op = ">=" if (auc_hi or 0) >= (auc_lo or 0) else "<="
        auc_dir = round(max(auc_hi or 0.5, auc_lo or 0.5), 3) if vals else None
        best = None
        if len(vals) >= MIN_TRAIN_FOR_RULES:
            ths = sorted({_quant(vals, q) for q in (0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)})
            med_v = _med(vals) or 0.0
            for th_raw in ths:
                th_clean = round(round(th_raw * spec[3], spec[4]) / spec[3], 6)
                ok_rows = [r for r in rows if _cond_ok(r["f"].get(k), op, th_clean) is True]
                no_rows = [r for r in rows if _cond_ok(r["f"].get(k), op, th_clean) is False]
                nok, nno = len(ok_rows), len(no_rows)
                if nok < 4 or nno < 3 or (nok / max(n, 1)) < 0.15 or (nok / max(n, 1)) > 0.85:
                    continue
                hok = sum(1 for r in ok_rows if r["hit"])
                hno = sum(1 for r in no_rows if r["hit"])
                hr_ok, hr_no = hok / nok, hno / nno
                lift = hr_ok - hr_no
                item = {"th": th_clean, "ok_n": nok, "no_n": nno,
                        "ok_hr": round(hr_ok, 3), "no_hr": round(hr_no, 3),
                        "lift": round(lift, 3),
                        "ok_avg": round(sum(r["ret_la"] for r in ok_rows) / nok, 3),
                        "no_avg": round(sum(r["ret_la"] for r in no_rows) / nno, 3)}
                if best is None or (item["lift"], -abs(th_clean - med_v)) > \
                                   (best["lift"], -abs(best["th"] - med_v)):
                    best = item
        enabled = bool(best and auc_dir is not None and auc_dir >= 0.54 and best["lift"] >= 0.03)
        weight = round(((auc_dir - 0.5) * 1.6 + (best["lift"] if best else 0.0)) * (n / (n + 10.0)), 4) if (enabled and best) else 0.0
        st = {
            "k": k, "label": label, "kind": "num", "op": op,
            "n_hit": len(hv), "n_miss": len(mv),
            "hit_med": round(_med(hv), 3) if hv else None, "miss_med": round(_med(mv), 3) if mv else None,
            "auc": auc_dir, "enabled": enabled, "weight": max(weight, 0.01) if enabled else 0.0,
            "th": best["th"] if best else None,
        }
        if best:
            st["t"] = "%s%s%.*f%s" % (label, op, spec[4], best["th"] * spec[3], spec[2])
            st.update({kk: best[kk] for kk in ("ok_n", "no_n", "ok_hr", "no_hr", "lift", "ok_avg", "no_avg")})
            st["tip"] = ("训练 n=%d（命中%d/未中%d）｜满足 %d 只命中 %s vs 不满足 %d 只命中 %s（lift %+.1f%%）｜命中中位 %s / 未中中位 %s" % (
                n, len(hv), len(mv), st["ok_n"], "%.0f%%" % (st["ok_hr"] * 100), st["no_n"], "%.0f%%" % (st["no_hr"] * 100),
                st["lift"] * 100, str(st["hit_med"]), str(st["miss_med"])))
        else:
            st["t"] = label + "（弱信号未启用）"
            st["tip"] = "训练样本不足或 AUC/提升度未达启用门槛（AUC≥0.54 且 lift≥3%）"
        num_stats.append(st)
        if enabled and best:
            cand_rules.append(dict(st))

    cand_rules.sort(key=lambda r: (-r["weight"], -r.get("lift", 0)))
    num_rules = cand_rules[:MAX_NUM_GENES]
    avg_w = (sum(r["weight"] for r in num_rules) / len(num_rules)) if num_rules else 0.08

    # 概念基因：样本数≥4、收缩后命中率较基准提升≥4pp，最多 2 个（概念标签为当前概念库，已在说明披露）
    by_c: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        for cn in set(r.get("concepts") or []):
            by_c.setdefault(cn, []).append(r)
    cands_c: List[Dict[str, Any]] = []
    concept_top: List[Dict[str, Any]] = []
    for cn, crows in by_c.items():
        m = len(crows)
        if m < 3:
            continue
        ch = sum(1 for r in crows if r["hit"])
        hr = ch / m
        shr = (ch + (base_hr or 0.5) * 6.0) / (m + 6.0)
        lift_s = shr - (base_hr or 0.5)
        enabled = bool(base_hr is not None and m >= 4 and m <= max(4, n - 3) and hr > (base_hr or 0) and lift_s >= 0.04)
        item = {"k": "concept:" + cn, "kind": "concept", "name": cn, "label": "概念·" + cn,
                "t": "概念·" + cn, "ok_n": m, "ok_hr": round(hr, 3),
                "shr_hr": round(shr, 3), "lift": round(shr - (base_hr or 0.0), 3),
                "lift_raw": round(hr - (base_hr or 0.0), 3),
                "enabled": enabled, "weight": round(avg_w * 0.5, 4) if enabled else 0.0}
        item["tip"] = ("概念标签·训练出现 %d 只命中 %d（%s），全样本基准 %s；收缩后 lift %+.1f%%" % (
            m, ch, "%.0f%%" % (hr * 100), "%.0f%%" % ((base_hr or 0) * 100), item["lift"] * 100))
        concept_top.append(item)
        if enabled:
            cands_c.append(item)
    cands_c.sort(key=lambda r: (-r["lift"], -r["ok_n"]))
    concept_rules = cands_c[:MAX_CONCEPT_GENES]
    concept_top.sort(key=lambda r: (-r["lift"], -r["ok_n"]))

    rules = sorted(num_rules + concept_rules, key=lambda r: (-r["weight"], -r.get("lift", 0)))
    warmup = (n < MIN_TRAIN_FOR_RULES) or (not rules)
    sig_src = json.dumps({"rv": RULE_VERSION, "bd": bd, "rules": [[r["k"], r.get("th"), r.get("weight")] for r in rules],
                          "train": [[r["base_date"], r["code"], r["hit"], r["ret_la"]] for r in rows]},
                         ensure_ascii=False, sort_keys=True)
    return {
        "rule_version": RULE_VERSION, "as_of_base": bd,
        "train_n": n, "train_hit": len(hits),
        "train_hit_rate": round(base_hr, 4) if base_hr is not None else None,
        "train_avg_ret": round(base_avg, 3) if base_avg is not None else None,
        "train_periods": periods, "train_base_from": b_min,
        "train_target_min": t_min, "train_target_max": t_max,
        "warmup": warmup, "mode": "warmup_score" if warmup else "gene_learned",
        "rules": rules,
        "factor_stats": [{k: v for k, v in st.items() if k != "tip"} for st in num_stats],
        "concept_top": [{k: v for k, v in c.items() if k != "tip"} for c in concept_top[:8]],
        "params": {"min_train": MIN_TRAIN_FOR_RULES, "max_num_genes": MAX_NUM_GENES,
                   "max_concept_genes": MAX_CONCEPT_GENES, "min_auc": 0.54, "min_lift": 0.03,
                   "gene_weight_formula": "w=(AUC-0.5)×1.6+max(lift,0)，再乘 n/(n+10) 收缩；概念权重=均值一半"},
        "sig": hashlib.sha1(sig_src.encode("utf-8")).hexdigest()[:14],
    }


def _eval_candidate_genes(feat: Dict[str, Any], concepts: List[str], model: Dict[str, Any]) -> Dict[str, Any]:
    rules = model.get("rules") or []
    if model.get("warmup") or not rules:
        fs = feat.get("factor_scores") or {}
        items = []
        for k, lab in (("mom5", "5日动量"), ("mom20", "20日动量"), ("vr", "量比"), ("amp", "振幅")):
            v = _num(fs.get(k))
            items.append({"k": "fs_" + k, "t": lab + "分位≥50%",
                          "tip": "训练样本不足（n=%d）预热期：仅按主模型四因子评分排序，不启用基因规则加权" % model.get("train_n", 0),
                          "ok": (v >= 0.5) if v is not None else None})
        avail = sum(1 for it in items if it["ok"] is not None)
        hit = sum(1 for it in items if it["ok"])
        return {"hit": hit, "avail": avail, "items": items, "eligible": True,
                "gene_score": None, "warmup": True}
    items, w_all, w_hit = [], 0.0, 0.0
    for r in rules:
        w = float(r.get("weight") or 0.0)
        if r.get("kind") == "concept":
            ok = r.get("name") in set(concepts or [])
        else:
            ok = _cond_ok(_num(feat.get(r["k"])), r.get("op", ">="), float(r.get("th")))
        if ok is not None:
            w_all += w
            if ok:
                w_hit += w
        items.append({"k": r["k"], "t": r.get("t") or r.get("label"), "tip": r.get("tip") or "", "ok": ok})
    gs = (w_hit / w_all) if w_all > 0 else 0.5
    return {"hit": sum(1 for it in items if it["ok"] is True),
            "avail": sum(1 for it in items if it["ok"] is not None),
            "items": items, "eligible": True, "gene_score": round(gs, 4), "warmup": False}


def _sym_board(sym: str) -> str:
    if sym.startswith("sh60") or sym.startswith("sz00"):
        return "主板"
    if sym.startswith("sz30"):
        return "创业板"
    return ""


def build_variant_v3(pred: Dict[str, Any], bd: str, variant: str, model: Dict[str, Any]) -> Dict[str, Any]:
    """候选池：主五股原选（全A picks ∪ 主板 picks_main）优先，缺位用收盘四因子综合分扩展至最多 8 只，推荐前 5。"""
    u = _gene_model_for_bd(bd)
    c2cs, _ = _concept_maps()
    all_p = pred.get("picks") or []
    mb_p = pred.get("picks_main") or []
    seeds: List[tuple] = []
    seen: set = set()

    def add_seed(p, origin):
        code = str(p.get("code") or "")
        sym = dc.norm_symbol(p.get("symbol") or code)
        if not code or sym in seen or len(seeds) >= POOL_MAX:
            return
        if variant == "main_board" and (p.get("board") or _sym_board(sym)) != "主板":
            return
        seen.add(sym)
        seeds.append((sym, p, origin))

    if variant == "main_board":
        for p in mb_p:
            add_seed(p, "main_board")
        for p in all_p:
            if (p.get("board") or "") == "主板":
                add_seed(p, "main_board_from_allA")
    else:
        for p in all_p:
            add_seed(p, "main_allA")
        for p in mb_p:
            add_seed(p, "main_board_extra")

    need = max(0, POOL_MAX - len(seeds))
    if need > 0 and u:
        ranked = sorted(u.items(), key=lambda kv: (-(kv[1].get("score") or 0), kv[0]))
        for sym, _feat in ranked:
            if len(seeds) >= POOL_MAX:
                break
            if sym in seen:
                continue
            bd_name = _sym_board(sym)
            if variant == "main_board" and bd_name != "主板":
                continue
            if bd_name not in ("主板", "创业板"):
                continue
            seen.add(sym)
            seeds.append((sym, None, "model_expand"))

    all_syms = [s for s, _, _ in seeds]
    names = _names_for(all_syms)
    rows: List[Dict[str, Any]] = []
    for sym, orig, origin in seeds:
        code = sym[-6:]
        feat = dict(u.get(sym) or {})
        if not feat and orig:
            f0 = orig.get("factors") or {}
            feat = {k: _num(f0.get(k)) for k in ("mom5", "mom20", "vr", "amp", "vola", "pos20")}
            feat.update({"base_pct": _num(orig.get("base_pct")), "turnover": _num(orig.get("turnover")),
                         "nmc": _num(orig.get("nmc_yi")), "score": _num(orig.get("score")),
                         "factor_scores": orig.get("factor_scores") or {}, "close": _num(orig.get("base_close"))})
        if not feat:
            continue
        bname = (orig or {}).get("board") or _sym_board(sym)
        name = (orig or {}).get("name") or names.get(sym) or code
        concepts = c2cs.get(code, [])
        origin_label = ("四因子扩展" if origin == "model_expand" else
                        ("主板原选" if origin in ("main_board", "main_board_extra") else "主组原选"))
        cand = {
            "code": code, "symbol": sym, "name": name, "board": bname,
            "base_close": feat.get("close"), "base_pct": feat.get("base_pct"),
            "turnover": feat.get("turnover"), "nmc_yi": feat.get("nmc"),
            "prob": (orig or {}).get("prob"), "prob_calibrated": (orig or {}).get("prob_calibrated"),
            "score": _num(feat.get("score")), "score_raw": _num(feat.get("score_raw")),
            "factors": {k: feat.get(k) for k in ("mom5", "mom20", "vr", "amp", "vola", "pos20")},
            "factor_scores": feat.get("factor_scores") or {},
            "concepts": concepts[:8],
            "pool_origin": origin, "origin_label": origin_label,
            "in_main_allA": bool(orig) or sym in {dc.norm_symbol(x.get("symbol") or x.get("code")) for x in all_p},
            "main_rank": (next((i + 1 for i, x in enumerate(all_p if variant != "main_board" else mb_p)
                                if str(x.get("code")) == code), None)),
            "_feat": feat,
        }
        cand["factors_snapshot"] = dict(cand["factors"])
        cand["factors_snapshot"].update({
            "turnover": cand["turnover"], "nmc": cand["nmc_yi"], "base_pct": cand["base_pct"],
            "score": cand["score"], "score_raw": cand["score_raw"],
            "factor_scores": cand["factor_scores"], "concepts": concepts[:12],
            **{k: feat.get(k) for k in ("clv", "ret3", "vol_trend", "amp5", "gap_open")},
        })
        ge = _eval_candidate_genes(feat, concepts, model)
        cand["_ge"] = ge
        rows.append(cand)

    scores = [r["score"] for r in rows if r.get("score") is not None]
    smin, smax = (min(scores), max(scores)) if scores else (0.0, 1.0)
    for r in rows:
        mn = ((r["score"] - smin) / (smax - smin)) if (r.get("score") is not None and smax > smin) else 0.5
        ge = r["_ge"]
        fs = mn if ge.get("gene_score") is None else (0.65 * ge["gene_score"] + 0.35 * mn)
        ge["final_score"] = round(fs, 4)
        ge["model_norm"] = round(mn, 4)
        r["final_score"] = round(fs, 4)
        r["gene_score"] = ge.get("gene_score")
        r["match"] = {"hit": ge["hit"], "avail": ge["avail"], "eligible": True,
                      "gene_score": ge.get("gene_score"), "final_score": ge["final_score"],
                      "items": ge["items"]}
        r["rule_hits"] = {
            "rule_version": RULE_VERSION, "gene_model_sig": model.get("sig"),
            "mode": model.get("mode"), "warmup": bool(model.get("warmup")),
            "hit": ge["hit"], "avail": ge["avail"],
            "gene_score": ge.get("gene_score"), "final_score": ge["final_score"],
            "items": [{"k": it["k"], "ok": it["ok"]} for it in ge["items"]],
        }
        r.pop("_feat", None)
        r.pop("_ge", None)

    rows.sort(key=lambda r: (-r["final_score"], -(r.get("score") or 0), r["code"]))
    # 主组原选优先锚定：主组原选保底 min(2, 原选入池数) 个名额，其余与扩展候选按基因综合分竞争
    pool_main_list = [r for r in rows if r["pool_origin"] != "model_expand"]
    min_main = min(2, len(pool_main_list))
    sel = list(pool_main_list[:min_main])
    chosen = {r["code"] for r in sel}
    for r in rows:
        if len(sel) >= MAX_PICK:
            break
        if r["code"] not in chosen:
            sel.append(r)
            chosen.add(r["code"])
    sel.sort(key=lambda r: (-r["final_score"], -(r.get("score") or 0), r["code"]))
    rest_full = [r for r in rows if r["code"] not in chosen]
    rest = [{"code": r["code"], "name": r["name"], "board": r["board"],
             "pool_origin": r["pool_origin"], "origin_label": r["origin_label"],
             "in_main_allA": r.get("in_main_allA"), "main_rank": r.get("main_rank"),
             "score": r["score"], "gene_score": r["gene_score"], "final_score": r["final_score"],
             "match": {"hit": r["match"]["hit"], "avail": r["match"]["avail"],
                       "gene_score": r["gene_score"], "final_score": r["final_score"],
                       "items": [{"k": it["k"], "ok": it["ok"]} for it in r["match"]["items"]]},
             "factors_snapshot": r.get("factors_snapshot")} for r in rest_full]
    pool_main_n = sum(1 for r in rows if r["pool_origin"] != "model_expand")
    return {
        "pool_size": len(rows), "pool_max": POOL_MAX, "pick_target": MAX_PICK,
        "pool_main_origin_n": pool_main_n,
        "sel_main_origin_n": sum(1 for r in sel if r["pool_origin"] != "model_expand"),
        "picks": sel, "rest": rest, "rule_version": RULE_VERSION,
    }


def _outcome_v3(picks: List[Dict[str, Any]], target_date: str, pred_oc: Optional[Dict[str, Any]],
                now: _dt.datetime, prev: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """逐只按主口径核验：主组已回填优先，扩展股/缺口用真实日K OHLC 同口径补齐；一字板剔除。"""
    today = now.date().isoformat()
    if prev and prev.get("status") == "ok" and not prev.get("pending_count"):
        return prev
    if target_date > today or (target_date == today and now.hour * 60 + now.minute < 15 * 60 + 5):
        return {"status": "pending", "rows": [], "summary": _summ([]), "expected": len(picks),
                "pending_count": len(picks)}
    by = {str(r.get("code")): r for r in ((pred_oc or {}).get("picks_result") or [])
          if isinstance(r, dict) and r.get("code") is not None}
    rows: List[Dict[str, Any]] = []
    n_up, n_k = 0, 0
    for p in picks:
        code = str(p.get("code"))
        r = by.get(code)
        if r and r.get("ret_la") is not None:
            rows.append({
                "code": code, "name": p.get("name"), "base_close": r.get("base_close"),
                "entry_open": r.get("entry_open"), "target_close": r.get("target_close"),
                "ret_la": r.get("ret_la"), "up_la": bool(r.get("up_la")), "hit": bool(r.get("up_la")),
                "ret_old": r.get("ret"), "excluded_yiziban": bool(r.get("is_oneword")),
                "pool_origin": p.get("pool_origin"), "factors_snapshot": p.get("factors_snapshot"),
                "rule_hits": p.get("rule_hits"), "source": "top5_outcome",
            })
            n_up += 1
            continue
        kr = rk.outcome_at(dc.norm_symbol(p.get("symbol") or code), target_date)
        if not kr:
            continue
        rows.append({
            "code": code, "name": p.get("name"), "base_close": kr.get("base_close"),
            "entry_open": kr.get("entry_open"), "target_close": kr.get("target_close"),
            "ret_la": kr.get("ret_la"), "up_la": bool(kr.get("up_la")), "hit": bool(kr.get("up_la")),
            "excluded_yiziban": bool(kr.get("excluded_yiziban")),
            "pool_origin": p.get("pool_origin"), "factors_snapshot": p.get("factors_snapshot"),
            "rule_hits": p.get("rule_hits"), "source": "kline_ohlc",
            "quote_time": kr.get("quote_time"),
        })
        n_k += 1
    summ = _summ(rows)
    excluded = summ.get("excluded_yiziban", 0)
    pending_n = max(0, len(picks) - len(rows))
    status = "ok" if (summ.get("n", 0) > 0 and pending_n == 0) else ("partial" if rows else "pending")
    return {"status": status, "objective": "next_open_to_close_up",
            "verified_at": now.isoformat(timespec="seconds"),
            "source": "top5_outcome+kline_ohlc", "source_counts": {"top5": n_up, "kline": n_k},
            "expected": len(picks), "pending_count": pending_n, "rows": rows, "summary": summ}


def _overall_status(outcome: Dict[str, Any], variants: Dict[str, Any]) -> str:
    states = [((outcome.get(vk) or {}).get("status"))
              for vk in ("allA", "main_board") if (variants.get(vk) or {}).get("picks")]
    if states and all(s == "ok" for s in states):
        return "verified"
    if any(s == "ok" for s in states) or any(s == "partial" for s in states):
        return "partial"
    if states and all(s == "legacy_unverified" for s in states):
        return "legacy_only"
    return "pending" if states else "empty"


def _legacy_outcome(picks: List[Dict[str, Any]], td: str, pred_oc: Optional[Dict[str, Any]],
                    now: _dt.datetime, prev: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """旧规则历史期次：名单不动；仅在尚未用主口径核验齐时，用真实日K补齐缺失 open/close（含早期 legacy_only）。"""
    if prev and prev.get("status") == "ok" and not prev.get("pending_count") and prev.get("summary", {}).get("n", 0) > 0:
        return prev
    if prev and prev.get("status") == "legacy_unverified":
        # 旧日志因上游无开盘价标 legacy 的期次，用真实日K补齐主口径核验（仍只用真实 OHLC）
        o_k = _outcome_v3(picks, td, pred_oc, now)
        return o_k if o_k.get("status") == "ok" else prev
    o = _outcome_v3(picks, td, pred_oc, now, prev)
    if o.get("status") in ("ok", "partial"):
        return o
    return prev or o


def _main_baseline_stats(preds_by_bd: Dict[str, Dict[str, Any]], bds: List[str], key: str,
                         now: _dt.datetime) -> Dict[str, Any]:
    n = h = 0
    s = 0.0
    for bd in bds:
        p = preds_by_bd.get(bd)
        if not p:
            continue
        td = str(p.get("target_date") or "")
        by = {str(r.get("code")): r for r in ((p.get("outcome") or {}).get("picks_result") or [])
              if isinstance(r, dict)}
        for pk in (p.get(key) or []):
            r = by.get(str(pk.get("code")))
            ret = r.get("ret_la") if r else None
            if ret is None and td <= now.date().isoformat():
                kr = rk.outcome_at(dc.norm_symbol(pk.get("symbol") or pk.get("code")), td)
                ret = kr.get("ret_la") if kr else None
            if ret is None:
                continue
            n += 1
            h += 1 if float(ret) > 0 else 0
            s += float(ret)
    return {"n": n, "hit": h, "hit_rate": round(h / n, 4) if n else None,
            "avg_return_la": round(s / n, 4) if n else None}


def _live_stats_v3(ordered: List[Dict[str, Any]], preds: List[Dict[str, Any]], now: _dt.datetime) -> Dict[str, Any]:
    by_bd = {str(p.get("base_date")): p for p in preds}
    v3e = [e for e in ordered if bool(e.get("gene_model"))]
    bds = [str(e.get("base_date")) for e in v3e]
    out: Dict[str, Any] = {"since_base": V3_EFFECTIVE_BASE, "periods": len(v3e)}
    for vk, pk_key in (("allA", "picks"), ("main_board", "picks_main")):
        n = h = 0
        s = 0.0
        for e in v3e:
            for r in ((e.get("outcome") or {}).get(vk) or {}).get("rows") or []:
                if r.get("ret_la") is None:
                    continue
                n += 1
                h += 1 if (r.get("hit") or r.get("up_la")) else 0
                s += float(r.get("ret_la") or 0)
        out[vk] = {"n": n, "hit": h, "hit_rate": round(h / n, 4) if n else None,
                   "avg_return_la": round(s / n, 4) if n else None}
        out["base_" + vk] = _main_baseline_stats(by_bd, bds, pk_key, now)
    return out


def _wf_replay(preds: List[Dict[str, Any]], now: _dt.datetime, kcache_sig: str,
               old_wf: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """新规则历史逐期走前模拟（仅研究评估，绝不写入 entries 实盘台账）：
    每期基因训练只用 target_date <= 当期基准日 的已到期主五股结果。"""
    today = now.date().isoformat()
    valid_preds = [p for p in preds if str(p.get("base_date") or "") <= today
                   and (_gene_model_for_bd(str(p.get("base_date"))))]
    sig_src = RULE_VERSION + "|" + kcache_sig + "|" + json.dumps(
        [[p.get("base_date"), p.get("created_at"), bool(p.get("outcome"))] for p in valid_preds],
        ensure_ascii=False) + "|" + today + ("|a" if now.hour * 60 + now.minute >= 905 else "|b")
    wf_sig = hashlib.sha1(sig_src.encode("utf-8")).hexdigest()[:14]
    if isinstance(old_wf, dict) and old_wf.get("sig") == wf_sig:
        return old_wf

    details: List[Dict[str, Any]] = []
    acc: Dict[str, Dict[str, Any]] = {}
    for vk in ("allA", "main_board"):
        acc[vk] = {"rn": 0, "rh": 0, "rs": 0.0, "bn": 0, "bh": 0, "bs": 0.0}

    for p in sorted(valid_preds, key=lambda x: str(x.get("base_date"))):
        bd, td = str(p.get("base_date")), str(p.get("target_date"))
        train_rows = _main_training_samples(preds, bd, now)
        model = _learn_gene_model(train_rows, bd)
        v_all = build_variant_v3(p, bd, "allA", model)
        v_mb = build_variant_v3(p, bd, "main_board", model)
        o_all = _outcome_v3(v_all["picks"], td, p.get("outcome"), now)
        o_mb = _outcome_v3(v_mb["picks"], td, p.get("outcome_main"), now)
        by_bd = {str(p.get("base_date")): p}
        b_all = _main_baseline_stats(by_bd, [bd], "picks", now)
        b_mb = _main_baseline_stats(by_bd, [bd], "picks_main", now)
        for vk, oc, base in (("allA", o_all, b_all), ("main_board", o_mb, b_mb)):
            for r in oc.get("rows") or []:
                if r.get("ret_la") is None:
                    continue
                acc[vk]["rn"] += 1
                acc[vk]["rh"] += 1 if r.get("up_la") else 0
                acc[vk]["rs"] += float(r.get("ret_la") or 0)
            # 主组对照只累加与参考组同期次（这里 b_* 已按当期计算；无到期参考时同样累计口径一致）
            acc[vk]["bn"] += base.get("n") or 0
            acc[vk]["bh"] += base.get("hit") or 0
            acc[vk]["bs"] += (base.get("avg_return_la") or 0) * (base.get("n") or 0)
        details.append({
            "base_date": bd, "target_date": td, "train_n": model["train_n"],
            "train_max_target": model["train_target_max"], "mode": model["mode"],
            "allA": {"names": [x["name"] for x in v_all["picks"]], **o_all["summary"]},
            "allA_base": b_all,
            "main_board": {"names": [x["name"] for x in v_mb["picks"]], **o_mb["summary"]},
            "main_base": b_mb,
        })

    summary: Dict[str, Any] = {}
    for vk in ("allA", "main_board"):
        a = acc[vk]
        summary[vk] = {
            "n": a["rn"], "hit": a["rh"],
            "hit_rate": round(a["rh"] / a["rn"], 4) if a["rn"] else None,
            "avg_return_la": round(a["rs"] / a["rn"], 4) if a["rn"] else None,
        }
        summary["base_" + vk] = {
            "n": a["bn"], "hit": a["bh"],
            "hit_rate": round(a["bh"] / a["bn"], 4) if a["bn"] else None,
            "avg_return_la": round(a["bs"] / a["bn"], 4) if a["bn"] else None,
        }
    return {
        "sig": wf_sig, "rule_version": RULE_VERSION,
        "note": "历史走前研究模拟：每期只用 target_date≤当期基准日 的主五股已到期样本学习基因、8选5；非当时实盘预登记名单，不写入实盘台账，不与前瞻成绩混算。",
        "from": details[0]["base_date"] if details else None,
        "to": details[-1]["base_date"] if details else None,
        "periods": len(details), "summary": summary, "details": details,
    }


def _archive_old_log_once(old_log: Dict[str, Any]) -> None:
    """升级规则版本前把旧版日志原字节留档到平台备份目录与云盘目录（幂等，不覆盖）。"""
    if not old_log or old_log.get("rule_version") == RULE_VERSION:
        return
    try:
        raw = json.dumps(old_log, ensure_ascii=False, indent=2).encode("utf-8")
        ver = str(old_log.get("rule_version") or "legacy").replace("/", "_")
        fn = "ref_group_log_pre_%s.json" % ver
        for d in (BACKUP_DIR, CLOUD_DIR):
            os.makedirs(d, exist_ok=True)
            fp = os.path.join(d, fn)
            if not os.path.isfile(fp):
                _atomic_write(fp, raw)
    except Exception:
        pass


def ensure(now=None, cloud_get_fn=None, force: bool = False) -> Dict[str, Any]:
    """盘后自动选出 + 到期核验 + 每日回填自动重学基因/短期规律（幂等）。

    M-22：加全局 RLock（同进程多线程串行）；跨进程由 atomic_io 唯一临时名保证不互相覆盖。
    """
    with _ENSURE_LOCK:
        return _ensure_locked(now=now, cloud_get_fn=cloud_get_fn, force=force)


def _ensure_locked(now=None, cloud_get_fn=None, force: bool = False) -> Dict[str, Any]:
    n = now or dc.bj_now()
    today = n.date().isoformat()
    hm = n.hour * 60 + n.minute
    old_log = load_log() or {}
    _archive_old_log_once(old_log)
    entries: Dict[str, Dict[str, Any]] = {
        str(e.get("id")): e for e in (old_log.get("entries") or [])
        if isinstance(e, dict) and e.get("id")
    }
    top5 = dc._read_data(cloud_get_fn, "data/top5_log.json") or {}
    preds = [p for p in (top5.get("predictions") or [])
             if isinstance(p, dict) and p.get("base_date") and p.get("target_date")
             and (p.get("picks") or p.get("picks_main"))]
    changed = False
    model_cache: Dict[str, Dict[str, Any]] = {}
    train_rows_cache: Dict[str, List[Dict[str, Any]]] = {}

    def get_model_and_train(bd: str):
        if bd not in model_cache:
            tr = _main_training_samples(preds, bd, n)
            train_rows_cache[bd] = tr
            model_cache[bd] = _learn_gene_model(tr, bd)
        return model_cache[bd]

    for pred in preds:
        bd = str(pred["base_date"])
        td = str(pred["target_date"])
        eid = "ref-" + bd
        e = entries.get(eid)
        # 当日 15:00 前不生成当日新期（盘中不定稿）
        if bd == today and hm < 15 * 60 and e is None:
            continue
        old_out = (e or {}).get("outcome") if isinstance(e, dict) else None
        old_out = old_out if isinstance(old_out, dict) else {}

        # 1) V3 生效日之前的历史实盘期次：原规则、原名单、原排序一律不改写；仅可补齐真实主口径核验
        is_v3_period = (bd >= V3_EFFECTIVE_BASE) or (e is not None and e.get("rule_version") == RULE_VERSION)
        frozen = any((old_out.get(vk) or {}).get("status") == "ok" for vk in ("allA", "main_board"))
        if not is_v3_period or (frozen and (e or {}).get("rule_version") != RULE_VERSION):
            if e is None:
                continue
            variants = e.get("variants") or {}
            outcome = dict(old_out)
            for vk, oc_key in (("allA", "outcome"), ("main_board", "outcome_main")):
                picks = (variants.get(vk) or {}).get("picks") or []
                if not picks:
                    continue
                prev = old_out.get(vk) if isinstance(old_out.get(vk), dict) else None
                if prev and prev.get("status") == "ok":
                    outcome[vk] = prev
                    continue
                o = _legacy_outcome(picks, td, pred.get(oc_key), n, prev)
                outcome[vk] = o or prev or {"status": "pending", "rows": [], "summary": _summ([])}
            overall = _overall_status(outcome, variants)
            new_e = dict(e)
            new_e.update({"status": overall, "outcome": outcome})
            if not _same(e, new_e):
                entries[eid] = new_e
                changed = True
            continue

        # 2) v3 期次：动态基因模型 + 8 候选选 5（目标日开盘前可因上游主组更新/训练回填而刷新并留痕）
        model = get_model_and_train(bd)
        src_sig = str(pred.get("created_at") or "")
        need_sel = (e is None or e.get("rule_version") != RULE_VERSION or
                    str((e.get("selection") or {}).get("source_created_at") or "") != src_sig or
                    (e.get("gene_model") or {}).get("sig") != model.get("sig"))
        if e is not None and (td < today or (td == today and hm >= 9 * 60 + 15)):
            need_sel = False   # 目标日集合竞价(09:15)起名单冻结，绝不事后换股（无旧记录时必须先选出）

        if need_sel:
            variants = {
                "allA": build_variant_v3(pred, bd, "allA", model),
                "main_board": build_variant_v3(pred, bd, "main_board", model),
            }
            old_sel = dict((e or {}).get("selection") or {})
            rev_hist = list(old_sel.get("revision_history") or [])
            if e is not None and (e.get("variants") or {}):
                prev_codes = {vk: [x.get("code") for x in ((e["variants"].get(vk) or {}).get("picks") or [])]
                              for vk in ("allA", "main_board")}
                new_codes = {vk: [x.get("code") for x in variants[vk]["picks"]] for vk in ("allA", "main_board")}
                if prev_codes != new_codes:
                    rev_hist.append({
                        "archived_at": n.isoformat(timespec="seconds"),
                        "reason": "规则升级/盘前重算（原名单保留可复核）",
                        "rule_version": e.get("rule_version"), "selection_time": old_sel.get("time"),
                        "picks": {vk: [(x.get("code"), x.get("name")) for x in ((e["variants"].get(vk) or {}).get("picks") or [])]
                                  for vk in ("allA", "main_board")},
                    })
                    rev_hist = rev_hist[-5:]
            sel = {
                "time": old_sel.get("time") or n.isoformat(timespec="seconds"),
                "last_recalc_at": (n.isoformat(timespec="seconds") if rev_hist else None),
                "session": "盘后自动（15:00 后）" if bd == today else "盘后自动",
                "rule_version": RULE_VERSION,
                "basis": "top5_log:" + str(pred.get("id") or eid) + "+tencent_kline_close",
                "source_created_at": src_sig, "auto": True,
                "pool_rule": "主五股 picks ∪ picks_main 优先（保留来源标记），不足 8 只按收盘四因子综合分补齐至最多 8 只",
                "pick_rule": "数值基因+概念基因按训练AUC/lift收缩权重打分：综合分=0.65×基因加权命中+0.35×四因子归一分；主组原选保底min(2,原选入池数)个名额，其余名额全体候选按综合分竞争，共5只",
                "pool_size": POOL_MAX, "pick_target": MAX_PICK,
            }
            if rev_hist:
                sel["revision_history"] = rev_hist
            sel.pop("backfill", None)
        else:
            variants = e.get("variants") or {}
            sel = e.get("selection") or {}
            model = e.get("gene_model") or model

        outcome: Dict[str, Any] = {}
        for vk, oc_key in (("allA", "outcome"), ("main_board", "outcome_main")):
            prev = old_out.get(vk) if isinstance(old_out.get(vk), dict) else None
            picks = (variants.get(vk) or {}).get("picks") or []
            outcome[vk] = _outcome_v3(picks, td, pred.get(oc_key), n, prev) if picks else {
                "status": "empty", "rows": [], "summary": _summ([]), "expected": 0, "pending_count": 0,
                "note": "候选池为空（无可用真实日K或主组名单），不补造。",
            }

        overall = _overall_status(outcome, variants)
        new_e = {
            "id": eid, "base_date": bd, "target_date": td, "status": overall,
            "selection": sel, "variants": variants, "gene_model": model,
            "outcome": outcome, "rule_version": RULE_VERSION,
            "objective": "next_open_to_close_up",
        }
        if not _same(e, new_e):
            entries[eid] = new_e
            changed = True

    ordered = sorted(entries.values(), key=lambda x: str(x.get("base_date") or ""))
    legacy_ordered = [e for e in ordered if not e.get("gene_model")]
    v3_ordered = [e for e in ordered if bool(e.get("gene_model"))]
    stats = _stats(ordered, preds)
    live_stats = _live_stats_v3(ordered, preds, n)
    kcache = rk.load_cache() or {}
    wf = _wf_replay(preds, n, str(kcache.get("updated_at") or ""), old_log.get("wf_replay"))
    latest_model = (v3_ordered[-1].get("gene_model") if v3_ordered else None) or get_model_and_train(
        max([str(p.get("base_date")) for p in preds if str(p.get("base_date")) <= today] or [today]))

    # 主五股短期规律漂移观察：每日回填后自动重算
    pat = analyze_patterns(ordered, preds, today)
    hist = [h for h in (old_log.get("pattern_history") or []) if isinstance(h, dict) and h.get("as_of")]
    if pat:
        same = bool(hist and hist[-1].get("as_of") == pat["as_of"]
                    and hist[-1].get("data_sig") == pat["data_sig"])
        if not same:
            hist = [h for h in hist if h.get("as_of") != pat["as_of"]]
            hist.append(pat)
            hist.sort(key=lambda h: str(h.get("as_of") or ""))
            hist = hist[-PATTERN_KEEP:]
        # pat 用本次新计算对象（note/verdict 随版本更新）；样本签名未变时不重复追加历史条数

    _stamp = n.isoformat(timespec="seconds")
    new_log = {
        "schema": "ref_group_log/v3",
        "title": "参考组（影子层）：主五股选池拓8 × 自动命中基因学习 · 每日盘后推荐5只 → 隔天主口径核验",
        "rule_version": RULE_VERSION,
        "v3_effective_base": V3_EFFECTIVE_BASE,
        "fit_end": FIT_END,
        "objective": "next_open_to_close_up",
        "objective_label": "次日开盘买→次日收盘，剔次日一字板",
        "updated_at": _stamp,
        "entries": ordered,
        "stats": stats,
        "legacy_stats": _stats(legacy_ordered, preds),
        "live_stats": live_stats,
        "wf_replay": wf,
        "legacy_rule_version": LEGACY_RULE_VERSION,
        "gene_summary": latest_model,
        "pattern": pat,
        "pattern_history": hist,
        "pattern_policy": {
            "auto": True, "window_days": 30, "as_of": today,
            "applies_to_rules": True,
            "note": "每日盘后选出前及回填后自动用「当期之前已到期」主五股真实样本重学基因规则与权重（时点内训练，禁未来函数）；同时保留单因子漂移观察。主模型权重与名单不受影响。",
        },
        "note": ("参考组 v3：候选池取主五股 picks∪picks_main 优先、不足 8 只按收盘四因子综合分补足（最多 8 只），"
                 "叠加主五股已到期命中样本自动提炼的数值+概念基因选前 5；12-22 及更早实盘期次保留旧 v2 规则名单不改写，"
                 "12-23 期原 v2 名单在 revision_history 与 pre-gene8 备份文件中留档。主模型 25%×4、v2.0.0/collecting 不变。"),
    }
    # M-22 幂等：内容无实质变更时沿用旧 updated_at（不因每次调用钟点不同而重写/漂移）
    def _drop_ts(o: Any) -> Any:
        return {k: v for k, v in o.items() if k != "updated_at"} if isinstance(o, dict) else o

    substantive_same = bool(old_log) and _same(_drop_ts(old_log), _drop_ts(new_log))
    if substantive_same:
        new_log["updated_at"] = old_log.get("updated_at") or _stamp
    need_write = (bool(force) or not substantive_same
                  or not os.path.isfile(OUT) or not os.path.isfile(BACKUP_OUT)
                  or not os.path.isfile(CLOUD_LATEST))
    if need_write:
        _write(new_log)
    else:
        new_log = old_log if old_log.get("entries") is not None else new_log
    return new_log


def tick(cloud_get_fn=None, now=None) -> None:
    """后台调度线程每 ~20s 调用；节流 20s；收盘后按需触发后台日K缓存刷新（非阻塞）。"""
    if now is None and time.time() - _TICK["t"] < 20:
        return
    _TICK["t"] = time.time()
    try:
        n = now or dc.bj_now()
        hm = n.hour * 60 + n.minute
        try:
            rk.refresh_async_if_due()
        except Exception:
            pass
        # 交易日 15:00 前：无盘后新选出、无到期核验，跳过整轮重算
        if dc.is_trading_day(n.date().isoformat()) and hm < 15 * 60:
            lg = load_log()
            if lg and lg.get("entries"):
                return
        ensure(now=n, cloud_get_fn=cloud_get_fn)
    except Exception:
        pass


if __name__ == "__main__":
    log = ensure(force=True)
    es = log["entries"]
    print("rule", log["rule_version"], "entries", len(es), "live_stats", json.dumps(log["live_stats"], ensure_ascii=False))
    print("wf summary", json.dumps(log["wf_replay"]["summary"], ensure_ascii=False))
    for e in es[-3:]:
        print(e["id"], e.get("rule_version"), e["status"], "allA",
              [(p.get("name"), p.get("pool_origin"), p.get("final_score")) for p in e["variants"]["allA"]["picks"]],
              "main", [p["name"] for p in e["variants"]["main_board"]["picks"]],
              "out_allA", (e["outcome"].get("allA") or {}).get("summary"))
