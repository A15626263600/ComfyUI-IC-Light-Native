# -*- coding: utf-8 -*-
"""
AI 命中规律参考组（10 交易日为一组 · 自动学习命中基因 · 自动升级）

定位（只做参考，不改主模型）：
  1) 覆盖平台内 5 类选股方法：全A五股(不限板块 / 仅主板)、09:45 AI选股、13:15 AI选股、06 AI连板选股；
  2) 每个方法都产出「参考组」：沿用该方法自身的选股方式（同池/同梯队/同数量），
     叠加 AI 从历史已核验命中样本里自动找出的「命中基因」（数值阈值 + 方向 + 权重）后复选；
  3) 参考组只做参考：不替换主组、不补位、不改主模型权重与排序；参考组数量恒等于主组数量；
  4) AI 规律按 10 个已验证交易日为一组（G1/G2...）：每日用最近 10 个已验证交易日的真实命中样本
     重新学习阈值/方向/权重；满 10 日自动进位到下一组，规则变化写入 upgrade_log；
  5) 只用真实已核验结果（next_open_to_close_up / pick_to_close），样本不足 12 条时明确标「预热期」，
     不启用统计基因、不臆造命中率，参考组按同法基础评分排序；历史命中只作统计参考，不构成投资建议。
"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
import os
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from engine import atomic_io as aio
from engine import daily_cycle as dc

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP_DIR = os.path.join(BASE_DIR, "snapshot")
DATA_DIR = os.path.join(SNAP_DIR, "data")
APP_DATA = os.path.join(BASE_DIR, "data")
OUT = os.path.join(DATA_DIR, "hit_gene_model.json")
TZ8 = _dt.timezone(_dt.timedelta(hours=8))

GEN_DAYS = 10          # AI 规律每组 10 个已验证交易日
MIN_TRAIN = 12         # 启用统计基因的最少已核验样本
MIN_SUPPORT = 5        # 单条规则满足/不满足两侧最少样本
MIN_AUC = 0.55
MIN_LIFT = 0.04
MAX_RULES = 4
MAX_OBS_DAYS = 60
TICK_EVERY = 120.0
SCHEMA = "hit_gene/v1"

METHOD_ORDER = ["top5_all", "top5_main", "pick945", "pick1315", "alpha"]
METHODS: Dict[str, Dict[str, Any]] = {
    "top5_all": {
        "label": "全A五股 · 不限板块", "short": "五股(全A)", "count": 5,
        "objective": "next_open_to_close_up",
        "objective_label": "次日开盘买→次日收盘（剔次日一字板）",
        "basis": "主五股 picks（全A）同池并集 picks_main；四因子评分 + AI命中基因复选",
    },
    "top5_main": {
        "label": "全A五股 · 仅主板", "short": "五股(主板)", "count": 5,
        "objective": "next_open_to_close_up",
        "objective_label": "次日开盘买→次日收盘（剔次日一字板）",
        "basis": "主五股 picks_main（仅主板）同池并集 picks；四因子评分 + AI命中基因复选",
    },
    "pick945": {
        "label": "09:45 AI选股", "short": "09:45 AI选股", "count": 5,
        "objective": "pick_to_close",
        "objective_label": "选中价→当日收盘（时点内验证）",
        "basis": "09:45 与 13:15 双时段候选 + 06观察池映射；同梯队各选 1 只，共 5 只",
    },
    "pick1315": {
        "label": "13:15 AI选股", "short": "13:15 AI选股", "count": 5,
        "objective": "pick_to_close",
        "objective_label": "选中价→当日收盘（时点内验证）",
        "basis": "13:15 与 09:45 双时段候选 + 06观察池映射；同梯队各选 1 只，共 5 只",
    },
    "alpha": {
        "label": "06 AI连板选股", "short": "06 AI连板", "count": 3,
        "objective": "next_open_to_close_up",
        "objective_label": "次日开盘买→次日收盘（剔次日一字板）",
        "basis": "主组持仓 ∪ 观察池同池；同 06 选股约束（同板块≤2、最多3）下按基础分+基因复选",
    },
}

# (key, label, unit, display_mult, display_dec)
NUM_FEATURES: List[Tuple[str, str, str, float, int]] = [
    ("mom5", "5日动量", "%", 1.0, 1),
    ("mom20", "20日动量", "%", 1.0, 1),
    ("vr", "量比", "", 1.0, 2),
    ("amp", "振幅", "%", 1.0, 1),
    ("vola", "波动", "", 1.0, 2),
    ("pos20", "20日位置", "%", 100.0, 0),
    ("base_pct", "T日涨幅", "%", 1.0, 1),
    ("turnover", "换手", "%", 1.0, 1),
    ("prob_pct", "模型概率", "%", 1.0, 1),
]
NUM_MAP = {x[0]: x for x in NUM_FEATURES}

_LOCK = threading.RLock()
_TICK = {"t": 0.0}


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------
def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        f = float(v)
        return f if math.isfinite(f) else None
    except Exception:
        return None


def _now(now: Optional[_dt.datetime] = None) -> _dt.datetime:
    return now or _dt.datetime.now(TZ8)


def _iso(n: _dt.datetime) -> str:
    return n.isoformat(timespec="seconds")


def _norm_code(v: Any) -> str:
    c = str(v or "").strip().lower()
    if c.startswith(("sh", "sz", "bj")):
        return c[2:]
    return c


def _sym(code: str) -> str:
    code = _norm_code(code)
    if code.startswith("6"):
        return "sh" + code
    if code.startswith(("0", "3")):
        return "sz" + code
    if code.startswith(("8", "4", "9")):
        return "bj" + code
    return code


def _sha(obj: Any) -> str:
    s = json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


def _prob_pct(prob: Any) -> Optional[float]:
    p = _num(prob)
    if p is None:
        return None
    return round(p * 100.0, 2) if p <= 1.0 else round(p, 2)


def _read_json(name: str, cloud_get_fn=None, app_data: bool = False) -> Optional[Dict[str, Any]]:
    if app_data:
        p = os.path.join(APP_DATA, name)
        try:
            with open(p, encoding="utf-8") as fh:
                return json.load(fh)
        except Exception:
            return None
    if cloud_get_fn is not None:
        try:
            r = cloud_get_fn("data/" + name, timeout=4.0)
            if getattr(r, "status_code", 0) == 200 and (getattr(r, "content", b"") or b"")[:1] == b"{":
                return r.json()
        except Exception:
            pass
    p = os.path.join(DATA_DIR, name)
    try:
        with open(p, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


def load_model() -> Optional[Dict[str, Any]]:
    try:
        with open(OUT, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 已核验命中样本：按方法聚合、按验证日存储（增量累积、不补造）
# ---------------------------------------------------------------------------
def _features_from(res: Dict[str, Any], pick: Dict[str, Any]) -> Dict[str, Any]:
    src = (res or {}).get("factors") or (pick or {}).get("factors") or {}
    f: Dict[str, Any] = {}
    for k in ("mom5", "mom20", "vr", "amp", "vola", "pos20"):
        f[k] = _num(src.get(k))
    bp = (pick or {}).get("base_pct")
    if bp is None:
        bp = (res or {}).get("base_pct")
    f["base_pct"] = _num(bp)
    f["turnover"] = _num((pick or {}).get("turnover"))
    prob = (res or {}).get("prob")
    if prob is None:
        prob = (pick or {}).get("prob")
    f["prob_pct"] = _prob_pct(prob)
    return f


def _top5_observed(top5: Optional[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {"top5_all": {}, "top5_main": {}}
    if not isinstance(top5, dict):
        return out
    for pred in top5.get("predictions") or []:
        if not isinstance(pred, dict):
            continue
        td = str(pred.get("target_date") or "")
        bd = str(pred.get("base_date") or "")
        if not td or not bd:
            continue
        for method, pk_key, oc_key in (("top5_all", "picks", "outcome"),
                                       ("top5_main", "picks_main", "outcome_main")):
            oc = pred.get(oc_key) or {}
            res = oc.get("picks_result") or []
            if not res:
                continue
            pickmap = {_norm_code(x.get("code")): x for x in (pred.get(pk_key) or [])
                       if isinstance(x, dict)}
            rows: List[Dict[str, Any]] = []
            for r in res:
                if not isinstance(r, dict):
                    continue
                code = _norm_code(r.get("code"))
                if not code:
                    continue
                if r.get("is_oneword") is True or r.get("tradable") is False:
                    continue
                hit = r.get("up_la") if r.get("up_la") is not None else r.get("up")
                ret = r.get("ret_la") if r.get("ret_la") is not None else r.get("ret")
                if hit is None or ret is None:
                    continue
                pm = pickmap.get(code) or {}
                board = pm.get("board")
                rows.append({
                    "code": code, "name": str(r.get("name") or pm.get("name") or ""),
                    "board": board, "bucket": None,
                    "hit": bool(hit), "ret": round(float(ret), 4),
                    "objective": "next_open_to_close_up",
                    "feat": _features_from(r, pm),
                })
            if rows:
                out[method][td] = {"date": td, "base_date": bd, "rows": rows,
                                   "objective": "next_open_to_close_up"}
    return out


def _top5_from_dv(dv: Optional[Dict[str, Any]], top5: Optional[Dict[str, Any]],
                  observed: Dict[str, Dict[str, Any]]) -> None:
    """本地 top5 快照滞后时，用 daily_verification 的真实主口径核验补齐当日；不覆盖已有记录。"""
    if not isinstance(dv, dict) or not isinstance(top5, dict):
        return
    t5 = dv.get("top5") or {}
    variants = t5.get("variants") or {}
    td = str(t5.get("target_date") or dv.get("verification_date") or "")
    bd = str(t5.get("base_date") or "")
    if not td or not bd:
        return
    preds = [p for p in (top5.get("predictions") or []) if isinstance(p, dict)]
    pred = None
    for p in preds:
        if str(p.get("base_date")) == bd and str(p.get("target_date")) == td:
            pred = p
    if pred is None:
        return
    for method, vk, pk_key in (("top5_all", "allA", "picks"),
                               ("top5_main", "main_board", "picks_main")):
        if observed.get(method, {}).get(td):
            continue
        rows_dv = ((variants.get(vk) or {}).get("rows") or [])
        if not rows_dv:
            continue
        pickmap = {_norm_code(x.get("code")): x for x in (pred.get(pk_key) or [])
                   if isinstance(x, dict)}
        rows = []
        for r in rows_dv:
            if not isinstance(r, dict) or r.get("excluded_yiziban"):
                continue
            hit, ret = r.get("hit"), r.get("ret_la")
            if hit is None or ret is None:
                continue
            code = _norm_code(r.get("code"))
            pm = pickmap.get(code) or {}
            rows.append({
                "code": code, "name": str(r.get("name") or pm.get("name") or ""),
                "board": pm.get("board"), "bucket": None,
                "hit": bool(hit), "ret": round(float(ret), 4),
                "objective": "next_open_to_close_up",
                "feat": _features_from(r, pm),
            })
        if rows:
            observed.setdefault(method, {})[td] = {
                "date": td, "base_date": bd, "rows": rows,
                "objective": "next_open_to_close_up"}


def _pick_observed(dv: Optional[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {"pick945": {}, "pick1315": {}}
    if not isinstance(dv, dict):
        return out
    intraday = dv.get("intraday") or {}
    for key, method in (("pick945", "pick945"), ("pick1315", "pick1315")):
        v = intraday.get(key) or {}
        date = str(v.get("data_date") or dv.get("verification_date") or "")
        rows = []
        for r in (v.get("rows") or []):
            if not isinstance(r, dict):
                continue
            if r.get("status") not in (None, "ok"):
                continue
            hit, ret = r.get("hit"), r.get("ret_pick_to_close")
            if hit is None or ret is None:
                continue
            prob = _num(r.get("prob"))
            rows.append({
                "code": _norm_code(r.get("code")), "name": str(r.get("name") or ""),
                "board": None, "bucket": r.get("bucket"),
                "hit": bool(hit), "ret": round(float(ret), 4),
                "objective": "pick_to_close",
                "feat": {"prob_pct": round(prob, 2) if prob is not None else None},
            })
        if date and rows:
            out[method][date] = {"date": date, "base_date": date, "rows": rows,
                                 "objective": "pick_to_close"}
    return out


def _alpha_observed(alpha: Optional[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """06 暂无独立已核验命中台账；不补造。若未来提供真实核验文件可按同结构接入。"""
    return {"alpha": {}}


def _merge_observed(old: Optional[Dict[str, Any]],
                    new: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    old_obs = (old or {}).get("observed") or {}
    for m in METHOD_ORDER:
        days: Dict[str, Any] = {}
        for d, rec in (old_obs.get(m) or {}).items():
            if isinstance(rec, dict) and rec.get("rows"):
                days[str(d)] = rec
        for d, rec in (new.get(m) or {}).items():
            if isinstance(rec, dict) and rec.get("rows"):
                days[str(d)] = rec
        keep = sorted(days)[-MAX_OBS_DAYS:]
        out[m] = {d: days[d] for d in keep}
    return out


# ---------------------------------------------------------------------------
# AI 命中规律学习（数值阈值 + 方向 + 提升度 + 权重；可选类别基因）
# ---------------------------------------------------------------------------
def _quantile(vals: List[float], q: float) -> float:
    s = sorted(vals)
    if not s:
        return 0.0
    if len(s) == 1:
        return s[0]
    pos = (len(s) - 1) * q
    lo = int(math.floor(pos))
    hi = min(len(s) - 1, lo + 1)
    frac = pos - lo
    return s[lo] * (1 - frac) + s[hi] * frac


def _median(vals: List[float]) -> Optional[float]:
    if not vals:
        return None
    s = sorted(vals)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def _auc(hv: List[float], mv: List[float]) -> Optional[float]:
    if not hv or not mv:
        return None
    wins = 0.0
    for a in hv:
        for b in mv:
            if a > b:
                wins += 1.0
            elif a == b:
                wins += 0.5
    return wins / (len(hv) * len(mv))


def _fmt_val(label: str, val: float, unit: str, mult: float, dec: int) -> str:
    return "%s %.{}f%s".format(dec) % (label, val * mult, unit) if False else \
        ("%s %.{d}f%s".format(d=dec) % (label, val * mult, unit))


def _learn_gene(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """从已核验样本学习命中基因；只用真实命中/未中标签，带 AUC / lift 门槛。"""
    n = len(rows)
    hits = [r for r in rows if r.get("hit")]
    hit_n = len(hits)
    base_hr = (hit_n / n) if n else None
    avg_ret = (sum(float(r.get("ret") or 0.0) for r in rows) / n) if n else None
    tds = sorted({str(r.get("date") or "") for r in rows if r.get("date")})
    cands: List[Dict[str, Any]] = []
    fstats: List[Dict[str, Any]] = []

    for spec in NUM_FEATURES:
        k, label, unit, mult, dec = spec
        hv, mv, vals = [], [], []
        for r in rows:
            v = _num((r.get("feat") or {}).get(k))
            if v is None:
                continue
            vals.append(v)
            if r.get("hit"):
                hv.append(v)
            else:
                mv.append(v)
        st: Dict[str, Any] = {"k": k, "label": label, "n_hit": len(hv), "n_miss": len(mv),
                              "hit_med": round(_median(hv), 3) if hv else None,
                              "miss_med": round(_median(mv), 3) if mv else None,
                              "auc": None, "enabled": False, "weight": 0.0, "t": label + "（样本不足）"}
        if len(hv) >= 3 and len(mv) >= 3 and len(vals) >= MIN_TRAIN:
            a_hi = _auc(hv, mv)
            a_lo = _auc([-x for x in hv], [-x for x in mv])
            if a_hi is not None and a_lo is not None:
                op = ">=" if a_hi >= a_lo else "<="
                auc = max(a_hi, a_lo)
                st["auc"] = round(auc, 3)
                best = None
                ths = sorted({round(_quantile(vals, q), 4) for q in (0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8)})
                for th in ths:
                    if op == ">=":
                        ok_rows = [r for r in rows if (_num((r.get("feat") or {}).get(k)) is not None
                                                       and _num((r.get("feat") or {}).get(k)) >= th)]
                    else:
                        ok_rows = [r for r in rows if (_num((r.get("feat") or {}).get(k)) is not None
                                                       and _num((r.get("feat") or {}).get(k)) <= th)]
                    no_rows = [r for r in rows if (_num((r.get("feat") or {}).get(k)) is not None
                                                   and r not in ok_rows)]
                    nok, nno = len(ok_rows), len(no_rows)
                    if nok < MIN_SUPPORT or nno < MIN_SUPPORT:
                        continue
                    share = nok / max(1, len(vals))
                    if share < 0.15 or share > 0.85:
                        continue
                    hr_ok = sum(1 for r in ok_rows if r.get("hit")) / nok
                    hr_no = sum(1 for r in no_rows if r.get("hit")) / nno
                    lift = hr_ok - hr_no
                    item = {"th": th, "nok": nok, "nno": nno, "ok_n": nok, "no_n": nno,
                            "ok_hr": round(hr_ok, 3), "no_hr": round(hr_no, 3),
                            "lift": round(lift, 3),
                            "ok_avg": round(sum(float(r.get("ret") or 0) for r in ok_rows) / nok, 3),
                            "no_avg": round(sum(float(r.get("ret") or 0) for r in no_rows) / nno, 3)}
                    if best is None or (item["lift"], -abs(th - (_median(vals) or 0.0))) > \
                                       (best["lift"], -abs(best["th"] - (_median(vals) or 0.0))):
                        best = item
                if best:
                    enabled = bool(auc >= MIN_AUC and best["lift"] >= MIN_LIFT)
                    weight = round(((auc - 0.5) * 1.6 + max(best["lift"], 0.0)) * (n / (n + 10.0)), 4)
                    st.update({kk: best[kk] for kk in ("ok_n", "no_n", "ok_hr", "no_hr", "lift",
                                                       "ok_avg", "no_avg")})
                    st["t"] = "%s%s%s" % (label, op, ("%.{d}f%s".format(d=dec) % (best["th"] * mult, unit)))
                    st["enabled"] = enabled
                    st["weight"] = weight if enabled else 0.0
                    st["op"], st["th"] = op, best["th"]
                    if enabled:
                        cands.append({
                            "kind": "num", "k": k, "label": label, "op": op, "th": best["th"],
                            "unit": unit, "mult": mult, "dec": dec,
                            "t": st["t"], "auc": round(auc, 3), "lift": best["lift"],
                            "ok_n": best["ok_n"], "no_n": best["no_n"],
                            "ok_hr": best["ok_hr"], "no_hr": best["no_hr"],
                            "ok_avg": best["ok_avg"], "no_avg": best["no_avg"],
                            "weight": weight,
                        })
        fstats.append(st)

    # 类别基因：板块 / 梯队（覆盖度门槛 + 收缩提升度）
    if n >= MIN_TRAIN:
        for ck, cname in (("board", "板块"), ("bucket", "梯队")):
            groups: Dict[str, List[Dict[str, Any]]] = {}
            for r in rows:
                v = r.get(ck)
                if v is None or str(v) == "":
                    continue
                groups.setdefault(str(v), []).append(r)
            for val, grows in groups.items():
                if len(grows) < MIN_SUPPORT or len(grows) > n - MIN_SUPPORT:
                    continue
                oth = [r for r in rows if r.get(ck) is not None and str(r.get(ck)) != val]
                if len(oth) < MIN_SUPPORT:
                    continue
                hr_ok = sum(1 for r in grows if r.get("hit")) / len(grows)
                hr_no = sum(1 for r in oth if r.get("hit")) / len(oth)
                lift = hr_ok - hr_no
                if lift < 0.08 or base_hr is None or hr_ok <= base_hr:
                    continue
                weight = round((lift * 1.2) * (n / (n + 10.0)), 4)
                cands.append({
                    "kind": "cat", "k": ck, "op": "==", "value": val,
                    "label": cname + "·" + val, "t": cname + "=" + val,
                    "auc": None, "lift": round(lift, 3),
                    "ok_n": len(grows), "no_n": len(oth),
                    "ok_hr": round(hr_ok, 3), "no_hr": round(hr_no, 3),
                    "ok_avg": round(sum(float(r.get("ret") or 0) for r in grows) / len(grows), 3),
                    "no_avg": round(sum(float(r.get("ret") or 0) for r in oth) / len(oth), 3),
                    "weight": weight,
                })

    cands.sort(key=lambda r: (-float(r["weight"]), -float(r.get("lift") or 0.0)))
    rules = cands[:MAX_RULES]
    warmup = bool(n < MIN_TRAIN or not rules)
    for st in fstats:
        if not st.get("enabled"):
            st["t"] = st["label"] + "（未达启用门槛）"
    sig = _sha([[r["kind"], r["k"], r.get("op"), r.get("th"), r.get("value"), r.get("weight")] for r in rules])
    return {
        "train_n": n, "train_hit": hit_n, "train_periods": len(tds),
        "train_hit_rate": round(base_hr, 4) if base_hr is not None else None,
        "train_avg_ret": round(avg_ret, 3) if avg_ret is not None else None,
        "train_target_min": tds[0] if tds else None, "train_target_max": tds[-1] if tds else None,
        "warmup": warmup, "mode": "warmup_base" if warmup else "gene_learned",
        "rules": rules, "rule_count": len(rules), "sig": sig,
        "rsi": "#%s" % (sig[:6],),
        "feature_stats": fstats,
        "params": {"min_train": MIN_TRAIN, "min_support": MIN_SUPPORT, "min_auc": MIN_AUC,
                   "min_lift": MIN_LIFT, "max_rules": MAX_RULES,
                   "weight_formula": "w=((AUC-0.5)×1.6+lift)×n/(n+10)；类别基因=lift×1.2×n/(n+10)"},
        "note": ("样本不足（%d 条 < %d）或规则未达 AUC≥%.2f/lift≥%.0f%%，预热期不启用统计基因，参考组按同法基础分排序"
                 % (n, MIN_TRAIN, MIN_AUC, MIN_LIFT * 100)) if warmup else
                ("已从最近 10 个验证日的 %d 条真实命中样本自动学习 %d 项基因；AUC/lift 与权重见上"
                 % (n, len(rules))),
    }


def _eval_gene(feat: Dict[str, Any], bucket: Any, board: Any,
               rules: List[Dict[str, Any]]) -> Dict[str, Any]:
    items: List[Dict[str, Any]] = []
    w_all = w_hit = 0.0
    for r in rules or []:
        w = float(r.get("weight") or 0.0)
        if r.get("kind") == "cat":
            v = bucket if r.get("k") == "bucket" else board
            ok = None if v is None or str(v) == "" else (str(v) == str(r.get("value")))
            val = v
        else:
            val = _num((feat or {}).get(r.get("k")))
            if val is None:
                ok = None
            else:
                ok = bool(val >= float(r.get("th"))) if r.get("op") == ">=" else bool(val <= float(r.get("th")))
        if ok is not None:
            w_all += w
            if ok:
                w_hit += w
        items.append({"k": r.get("k"), "t": r.get("t") or r.get("label"), "ok": ok,
                      "weight": w, "val": val})
    gs = round(w_hit / w_all, 4) if w_all > 0 else None
    return {"items": items, "gene_score": gs,
            "gene_hit": sum(1 for x in items if x["ok"] is True),
            "gene_avail": sum(1 for x in items if x["ok"] is not None)}


def _norm_map(vals: List[Optional[float]]) -> List[Optional[float]]:
    nums = [v for v in vals if v is not None]
    if not nums:
        return [None for _ in vals]
    lo, hi = min(nums), max(nums)
    out: List[Optional[float]] = []
    for v in vals:
        if v is None:
            out.append(None)
        elif hi - lo < 1e-12:
            out.append(1.0)
        else:
            out.append(round((v - lo) / (hi - lo), 4))
    return out


def _final_score(base_norm: Optional[float], gene_score: Optional[float],
                 has_rules: bool) -> Optional[float]:
    if base_norm is None and gene_score is None:
        return None
    b = base_norm if base_norm is not None else 0.0
    if has_rules and gene_score is not None:
        return round(0.6 * b + 0.4 * gene_score, 4)
    return round(b, 4)


# ---------------------------------------------------------------------------
# 当前主组与参考组（同方法、同数量）
# ---------------------------------------------------------------------------
def _bucket_key(raw: Any, lbc: Any = None, bucket_name: Any = None) -> Optional[str]:
    s = str(raw or "").strip()
    m = {"趋势股": "trend", "trend": "trend", "首板": "first", "first": "first",
         "二板": "b2", "二连板": "b2", "b2": "b2", "三板": "b3", "三连板": "b3", "b3": "b3",
         "四板": "b4", "b4": "b4", "五板": "b5", "b5": "b5", "六板": "b6", "b6": "b6",
         "板块龙头": "sector", "sector": "sector"}
    if s in m:
        return m[s]
    if s:
        return s
    bn = str(bucket_name or "").strip()
    if bn in m:
        return m[bn]
    lb = _num(lbc)
    if lb is not None and lb >= 1:
        return "first" if lb == 1 else ("b%d" % min(6, int(lb)))
    return None


def _bucket_label(b: Any) -> str:
    return {"trend": "趋势股", "first": "首板", "b2": "二板", "b3": "三板", "b4": "四板",
            "b5": "五板", "b6": "六板", "sector": "板块龙头"}.get(str(b), str(b or "—"))


def _cand_from_top5(p: Dict[str, Any], origin: str) -> Dict[str, Any]:
    code = _norm_code(p.get("code"))
    feat = _features_from({}, p)
    sc = _num(p.get("score"))
    if sc is None:
        sc = _num(p.get("prob"))
    return {"code": code, "symbol": str(p.get("symbol") or _sym(code)),
            "name": str(p.get("name") or ""), "board": p.get("board"),
            "bucket": None, "base_score": sc, "prob_pct": feat.get("prob_pct"),
            "score": _num(p.get("score")), "feat": feat, "origin": origin}


def _top5_pred(top5: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    if not isinstance(top5, dict):
        return None
    preds = [p for p in (top5.get("predictions") or []) if isinstance(p, dict)
             and p.get("base_date") and (p.get("picks") or p.get("picks_main"))]
    if not preds:
        return None
    preds.sort(key=lambda p: (str(p.get("base_date") or ""), str(p.get("created_at") or "")))
    return preds[-1]


def _choose_reference(cands: List[Dict[str, Any]], target: int, rules: List[Dict[str, Any]],
                      base_key: str = "base_norm") -> List[Dict[str, Any]]:
    ordered = sorted(
        cands,
        key=lambda c: (-(float(c.get("final_score")) if c.get("final_score") is not None else -1.0),
                       -(float(c.get("base_score")) if c.get("base_score") is not None else -1.0),
                       str(c.get("code") or "")))
    picked, used = [], set()
    for c in ordered:
        code = c.get("code")
        if not code or code in used:
            continue
        picked.append(c)
        used.add(code)
        if len(picked) >= target:
            break
    return picked


def _top5_group(pred: Dict[str, Any], method: str, gene: Dict[str, Any]) -> Dict[str, Any]:
    cfg = METHODS[method]
    main_key = "picks" if method == "top5_all" else "picks_main"
    other_key = "picks_main" if method == "top5_all" else "picks"
    main_raw = [x for x in (pred.get(main_key) or []) if isinstance(x, dict)]
    other_raw = [x for x in (pred.get(other_key) or []) if isinstance(x, dict)]
    if not main_raw:
        main_raw = other_raw
    main = [_cand_from_top5(x, "主组·同法原选") for x in main_raw]
    main_codes = {c["code"] for c in main}
    pool, seen = [], set()
    for x in main_raw + other_raw:
        c = _cand_from_top5(x, "主组·主板原选" if method == "top5_all" else "主组·全A原选")
        if c["code"] in seen:
            continue
        seen.add(c["code"])
        c["is_main"] = c["code"] in main_codes
        pool.append(c)
    norms = _norm_map([c.get("base_score") for c in pool])
    for c, bn in zip(pool, norms):
        c["base_norm"] = bn
        ev = _eval_gene(c.get("feat") or {}, c.get("bucket"), c.get("board"), gene.get("rules") or [])
        c["gene_score"] = ev["gene_score"]
        c["gene_hit"] = ev["gene_hit"]
        c["gene_avail"] = ev["gene_avail"]
        c["gene_items"] = ev["items"]
        c["final_score"] = _final_score(bn, ev["gene_score"], bool(gene.get("rules")))
    target = len(main) or int(cfg["count"])
    ref = _choose_reference(pool, target, gene.get("rules") or [])
    main_cards = _cards_from_pool(pool, main_codes, None, gene, main_raw)
    ref_cards = _cards_from_pool(pool, main_codes, ref, gene, main_raw)
    return _pack_group(method, main_cards, ref_cards, gene, {
        "pool_size": len(pool), "pool_max": len(pool),
        "source_base_date": pred.get("base_date"), "source_target_date": pred.get("target_date"),
        "source_pred_id": pred.get("id"),
        "pool_rule": "主组 picks ∪ picks_main 同池（各 5 只），不新增外部候选",
    })


def _decorate_cand(c: Dict[str, Any], base_norm: Optional[float],
                   gene: Dict[str, Any]) -> Dict[str, Any]:
    c["base_norm"] = base_norm
    ev = _eval_gene(c.get("feat") or {}, c.get("bucket"), c.get("board"), gene.get("rules") or [])
    c["gene_score"] = ev["gene_score"]
    c["gene_hit"] = ev["gene_hit"]
    c["gene_avail"] = ev["gene_avail"]
    c["gene_items"] = ev["items"]
    c["final_score"] = _final_score(base_norm, ev["gene_score"], bool(gene.get("rules")))
    return c


def _card(c: Dict[str, Any], rank: int, is_main: bool, main_rank: Optional[int]) -> Dict[str, Any]:
    return {
        "code": c.get("code"), "symbol": c.get("symbol") or _sym(c.get("code")),
        "name": c.get("name"), "board": c.get("board"), "bucket": c.get("bucket"),
        "bucket_label": _bucket_label(c.get("bucket")),
        "rank": rank, "main_rank": main_rank, "is_main": bool(is_main),
        "base_score": c.get("base_score"), "base_norm": c.get("base_norm"),
        "prob_pct": c.get("prob_pct"), "score": c.get("score"),
        "gene_score": c.get("gene_score"), "gene_hit": c.get("gene_hit"),
        "gene_avail": c.get("gene_avail"), "gene_items": c.get("gene_items") or [],
        "final_score": c.get("final_score"), "feat": c.get("feat") or {},
        "origin": c.get("origin"),
    }


def _cards_from_pool(pool: List[Dict[str, Any]], main_codes: set,
                     picks: Optional[List[Dict[str, Any]]], gene: Dict[str, Any],
                     main_raw: Optional[List[Dict[str, Any]]] = None,
                     main_order: Optional[List[str]] = None) -> List[Dict[str, Any]]:
    by = {c.get("code"): c for c in pool}
    if picks is None:
        if main_order:
            src = [by[x] for x in main_order if x in by]
        else:
            src = [c for c in pool if c.get("code") in main_codes]
        ranks = {c.get("code"): i + 1 for i, c in enumerate(src)}
        return [_card(c, i + 1, True, ranks.get(c.get("code"))) for i, c in enumerate(src)]
    main_rank = {c.get("code"): i + 1 for i, c in enumerate(
        ([by[x] for x in (main_order or []) if x in by] or [c for c in pool if c.get("code") in main_codes]))}
    return [_card(c, i + 1, bool(c.get("code") in main_codes), main_rank.get(c.get("code")))
            for i, c in enumerate(picks)]


def _pack_group(method: str, main_cards: List[Dict[str, Any]], ref_cards: List[Dict[str, Any]],
                gene: Dict[str, Any], extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    cfg = METHODS[method]
    g = {
        "method": method, "label": cfg["label"], "short": cfg["short"],
        "objective": cfg["objective"], "objective_label": cfg["objective_label"],
        "main_count": len(main_cards), "reference_count": len(ref_cards),
        "same_count": len(main_cards) == len(ref_cards),
        "count_target": len(main_cards), "main": main_cards, "reference": ref_cards,
        "warmup": bool(gene.get("warmup")), "rule_count": len(gene.get("rules") or []),
        "gene_model": {k: gene.get(k) for k in (
            "train_n", "train_hit", "train_periods", "train_hit_rate", "train_avg_ret",
            "train_target_min", "train_target_max", "warmup", "mode", "rules", "rule_count",
            "sig", "rsi", "params", "note")},
        "note": ("参考组与主组同数量 %d 只：沿用同法基础评分（权重 0.6）叠加 AI 命中基因命中率（权重 0.4）复选；"
                 "不替换主组、不补位、不改主模型。%s"
                 % (len(main_cards), "当前为预热期（同法已核验样本不足），仅按基础分同法复选。" if gene.get("warmup") else "")),
    }
    if extra:
        g.update(extra)
    return g


def _pick_candidate_from_row(r: Dict[str, Any], origin: str, bucket: Optional[str] = None) -> Dict[str, Any]:
    code = _norm_code(r.get("code"))
    prob = _num(r.get("prob"))
    base = (prob / 100.0) if prob is not None else None
    return {
        "code": code, "symbol": str(r.get("symbol") or _sym(code)),
        "name": str(r.get("name") or ""), "board": r.get("board"),
        "bucket": bucket or _bucket_key(r.get("bucket"), r.get("lbc"), r.get("bucket_name")),
        "base_score": base, "prob_pct": round(prob, 2) if prob is not None else None,
        "score": _num(r.get("score")), "feat": {"prob_pct": round(prob, 2) if prob is not None else None},
        "origin": origin,
    }


def _pick_group(method: str, inputs: Dict[str, Any], gene: Dict[str, Any]) -> Dict[str, Any]:
    cfg = METHODS[method]
    cur_key = "pick945" if method == "pick945" else "pick1315"
    oth_key = "pick1315" if method == "pick945" else "pick945"
    main_raw = [x for x in ((inputs.get(cur_key) or {}).get("picks") or []) if isinstance(x, dict)]
    other_raw = [x for x in ((inputs.get(oth_key) or {}).get("picks") or []) if isinstance(x, dict)]
    watch_raw = [x for x in ((inputs.get("alpha") or {}).get("watch") or []) if isinstance(x, dict)]
    main = [_pick_candidate_from_row(r, "主组·同法原选") for r in main_raw]
    main_rank = {c["code"]: i + 1 for i, c in enumerate(main)}
    main_codes = set(main_rank)
    # 池按 (梯队, 代码) 去重，允许同一只股票在不同梯队作为候选（选时再按代码去重）
    pool: List[Dict[str, Any]] = []
    seen = set()
    for r in main_raw:
        c = _pick_candidate_from_row(r, "主组·同法原选")
        key = (c.get("bucket"), c["code"])
        if key in seen:
            continue
        seen.add(key)
        pool.append(c)
    for r in other_raw:
        c = _pick_candidate_from_row(r, "双时段同法候选")
        key = (c.get("bucket"), c["code"])
        if key in seen:
            continue
        seen.add(key)
        pool.append(c)
    for r in watch_raw:
        b = _bucket_key(r.get("bucket"), r.get("lbc"), r.get("bucket_name"))
        c = _pick_candidate_from_row(r, "06观察池映射候选", bucket=b)
        key = (c.get("bucket"), c["code"])
        if not c["code"] or key in seen:
            continue
        seen.add(key)
        c["base_score"] = None
        pool.append(c)
    norms = _norm_map([c.get("base_score") for c in pool])
    pool_by_key = {}
    for c, bn in zip(pool, norms):
        _decorate_cand(c, bn, gene)
        pool_by_key[(c.get("bucket"), c["code"])] = c
    target = len(main) or int(cfg["count"])
    # 主组卡片（主组原始顺序；字段用同池归一分后的对象）
    main_cards = []
    for i, c in enumerate(main):
        d = pool_by_key.get((c.get("bucket"), c["code"])) or _decorate_cand(c, 1.0, gene)
        main_cards.append(_card(d, i + 1, True, i + 1))
    # 同法复选：同梯队各 1 只（先覆盖主组梯队集合），再按综合分补齐到同数量
    main_buckets = [c.get("bucket") for c in main]
    buckets = [b for b in main_buckets if b]
    for c in pool:
        if c.get("bucket") and c.get("bucket") not in buckets:
            buckets.append(c.get("bucket"))
    picked: List[Dict[str, Any]] = []
    used = set()
    for b in buckets:
        cand = [c for c in pool if c.get("bucket") == b and c["code"] not in used
                and c.get("base_score") is not None]
        if not cand:
            cand = [c for c in pool if c.get("bucket") == b and c["code"] not in used]
        cand.sort(key=lambda c: (-(c.get("final_score") if c.get("final_score") is not None else -1),
                                 -(c.get("base_score") if c.get("base_score") is not None else -1),
                                 str(c.get("code"))))
        if cand:
            picked.append(cand[0])
            used.add(cand[0]["code"])
        if len(picked) >= target:
            break
    if len(picked) < target:
        rest = [c for c in pool if c["code"] not in used and c.get("base_score") is not None]
        rest.sort(key=lambda c: (-(c.get("final_score") if c.get("final_score") is not None else -1),
                                 str(c.get("code"))))
        for c in rest:
            if c["code"] in used:
                continue
            picked.append(c)
            used.add(c["code"])
            if len(picked) >= target:
                break
    ref_cards = [_card(c, i + 1, c["code"] in main_codes, main_rank.get(c["code"]))
                 for i, c in enumerate(picked[:target])]
    # 保证同数量：极端缺失时以主组对象补齐（仍标参考组，不补造新代码）
    if len(ref_cards) < target:
        for c in main:
            if len(ref_cards) >= target:
                break
            if c["code"] in {x["code"] for x in ref_cards}:
                continue
            d = pool_by_key.get((c.get("bucket"), c["code"])) or _decorate_cand(c, 1.0, gene)
            ref_cards.append(_card(d, len(ref_cards) + 1, True, main_rank.get(c["code"])))
    return _pack_group(method, main_cards, ref_cards, gene, {
        "pool_size": len(pool), "pool_max": len(pool),
        "source_date": (inputs.get(cur_key) or {}).get("latest_date"),
        "pool_rule": "双时段候选并集 + 06观察池映射（同梯队候选）；参考组仍按同法每梯队 1 只、同数量复选，不替换主组",
    })


def _alpha_group(inputs: Dict[str, Any], gene: Dict[str, Any]) -> Dict[str, Any]:
    alpha = inputs.get("alpha") or {}
    holds = [x for x in (alpha.get("holds") or []) if isinstance(x, dict)]
    watch = [x for x in (alpha.get("watch") or []) if isinstance(x, dict)]
    main = []
    for r in holds:
        b = _bucket_key(r.get("bucket"), r.get("lbc"), r.get("bucket_name"))
        c = _pick_candidate_from_row(r, "主组·06持仓", bucket=b)
        c["board"] = r.get("board") or c.get("board")
        main.append(c)
    main_rank = {c["code"]: i + 1 for i, c in enumerate(main)}
    main_codes = set(main_rank)
    pool, seen = [], set()
    for r in holds + watch:
        code = _norm_code(r.get("code"))
        if not code or code in seen:
            continue
        seen.add(code)
        b = _bucket_key(r.get("bucket"), r.get("lbc"), r.get("bucket_name"))
        c = _pick_candidate_from_row(r, "06同池候选" if code not in main_codes else "主组·06持仓", bucket=b)
        c["board"] = r.get("board") or c.get("board")
        pool.append(c)
    norms = _norm_map([c.get("base_score") for c in pool])
    by_code = {}
    for c, bn in zip(pool, norms):
        _decorate_cand(c, bn, gene)
        by_code[c["code"]] = c
    target = len(main) or int(METHODS["alpha"]["count"])
    picked, used, board_cnt = [], set(), {}
    for c in sorted(pool, key=lambda c: (-(c.get("final_score") if c.get("final_score") is not None else -1),
                                        -(c.get("base_score") if c.get("base_score") is not None else -1),
                                        str(c.get("code")))):
        if c["code"] in used:
            continue
        bd = str(c.get("board") or "")
        if bd and board_cnt.get(bd, 0) >= 2:
            continue
        picked.append(c)
        used.add(c["code"])
        if bd:
            board_cnt[bd] = board_cnt.get(bd, 0) + 1
        if len(picked) >= target:
            break
    if len(picked) < target:
        for c in pool:
            if c["code"] not in used:
                picked.append(c)
                used.add(c["code"])
                if len(picked) >= target:
                    break
    main_cards = []
    for i, c in enumerate(main):
        d = by_code.get(c["code"]) or _decorate_cand(c, 1.0, gene)
        main_cards.append(_card(d, i + 1, True, i + 1))
    ref_cards = [_card(c, i + 1, c["code"] in main_codes, main_rank.get(c["code"]))
                 for i, c in enumerate(picked[:target])]
    if len(ref_cards) < target:
        for c in main:
            if len(ref_cards) >= target:
                break
            if c["code"] in {x["code"] for x in ref_cards}:
                continue
            d = by_code.get(c["code"]) or _decorate_cand(c, 1.0, gene)
            ref_cards.append(_card(d, len(ref_cards) + 1, True, main_rank.get(c["code"])))
    return _pack_group("alpha", main_cards, ref_cards, gene, {
        "pool_size": len(pool), "pool_max": len(pool),
        "source_date": alpha.get("date"),
        "pool_rule": "06 主组持仓 ∪ 观察池同池；同 06 约束（最多 3 只、同板块≤2）复选；观察池无概率字段时按低基础分处理",
    })


# ---------------------------------------------------------------------------
# 10 日一组 · 自动升级
# ---------------------------------------------------------------------------
def _generation(dates: List[str]) -> Dict[str, Any]:
    n_days = len(dates)
    if n_days <= 0:
        idx, day_in = 1, 0
    else:
        idx = (n_days - 1) // GEN_DAYS + 1
        day_in = n_days - (idx - 1) * GEN_DAYS
    window = dates[-GEN_DAYS:]
    return {
        "id": "G%d" % idx, "index": idx, "capacity": GEN_DAYS,
        "verified_days": n_days, "day_in_gen": day_in,
        "remaining_days": max(0, GEN_DAYS - day_in),
        "complete": bool(day_in >= GEN_DAYS and n_days > 0),
        "window_from": window[0] if window else None,
        "window_to": window[-1] if window else None,
        "window_dates": window,
        "next_upgrade": ("满 %d 个验证日后，下一验证日自动切换 G%d（规则变化写入升级记录）"
                         % (GEN_DAYS, idx + 1)),
        "rule": "每 %d 个已验证交易日为一组；每日用最近 %d 个验证日的真实命中样本重学阈值/方向/权重，满组自动进位"
                % (GEN_DAYS, GEN_DAYS),
    }


def _method_summary(method: str, obs: Dict[str, Dict[str, Any]], window_dates: List[str]) -> Dict[str, Any]:
    days = obs.get(method) or {}
    all_dates = sorted(days)
    wrows = []
    for d in window_dates:
        rec = days.get(d)
        if not rec:
            continue
        for r in rec.get("rows") or []:
            rr = dict(r)
            rr["date"] = d
            wrows.append(rr)
    n = len(wrows)
    hit = sum(1 for r in wrows if r.get("hit"))
    avg = round(sum(float(r.get("ret") or 0.0) for r in wrows) / n, 3) if n else None
    return {
        "method": method, "verified_days": len(all_dates), "window_days": len([d for d in window_dates if d in days]),
        "samples": n, "hit": hit,
        "hit_rate": round(hit / n, 4) if n else None,
        "avg_ret": avg,
        "latest_verified_date": all_dates[-1] if all_dates else None,
        "objective": METHODS[method]["objective"],
        "objective_label": METHODS[method]["objective_label"],
        "rows": wrows,
    }


def _comparison(obs: Dict[str, Dict[str, Any]], summaries: Dict[str, Any]) -> Dict[str, Any]:
    all_dates = sorted({d for m in METHOD_ORDER for d in (obs.get(m) or {})})
    dates = all_dates[-GEN_DAYS:]
    rows = []
    for d in reversed(dates):
        cell = {}
        for m in METHOD_ORDER:
            rec = (obs.get(m) or {}).get(d)
            if rec and rec.get("rows"):
                rs = rec["rows"]
                hit = sum(1 for r in rs if r.get("hit"))
                avg = sum(float(r.get("ret") or 0.0) for r in rs) / len(rs)
                cell[m] = {"n": len(rs), "hit": hit, "hit_rate": round(hit / len(rs), 4),
                           "avg_ret": round(avg, 3), "objective": METHODS[m]["objective"],
                           "status": "verified"}
            else:
                cell[m] = {"n": 0, "hit": 0, "hit_rate": None, "avg_ret": None,
                           "objective": METHODS[m]["objective"], "status": "pending"}
        rows.append({"date": d, "methods": cell})
    return {
        "dates": dates, "rows": rows,
        "summary": {m: {k: summaries[m].get(k) for k in (
            "verified_days", "samples", "hit", "hit_rate", "avg_ret", "latest_verified_date",
            "objective", "objective_label")} for m in METHOD_ORDER},
        "note": ("命中口径：全A五股/06 AI连板=next_open_to_close_up（次日开盘买→次日收盘，剔次日一字板）；"
                 "09:45/13:15 AI选股=pick_to_close（选中价→当日收盘，时点内验证）。两种口径分列、不混算；"
                 "样本不足或未到期显示「待核验」，不补造。"),
    }


# ---------------------------------------------------------------------------
# 构建 / 持久化
# ---------------------------------------------------------------------------
def _load_inputs(cloud_get_fn=None) -> Dict[str, Any]:
    top5 = _read_json("top5_log.json", cloud_get_fn)
    pick945 = _read_json("pick945.json", cloud_get_fn)
    pick1315 = _read_json("pick1315.json", cloud_get_fn)
    dv = _read_json("daily_verification.json", cloud_get_fn)
    alpha = _read_json("alpha_signals.json", None, app_data=True)
    if alpha is None:
        alpha = _read_json("alpha_signals.json", cloud_get_fn)
    # 上游快照滞后 / 空名单时，用 daily_verification 当日真实时点名单兜底（等价于云端当日留痕）
    dv = dv or {}
    dv_date = str(dv.get("verification_date") or "")
    intraday = dv.get("intraday") or {}
    for key, name in (("pick945", "pick945"), ("pick1315", "pick1315")):
        cur = {"pick945": pick945, "pick1315": pick1315}[key] or {}
        latest = str(cur.get("latest_date") or "")
        rows = (intraday.get(name) or {}).get("rows") or []
        if rows and (not (cur.get("picks") or []) or (dv_date and latest < dv_date)):
            if key == "pick945":
                pick945 = dict(cur)
                pick945.update({"latest_date": (intraday.get(name) or {}).get("data_date") or dv_date,
                                "picks": rows, "source": "daily_verification"})
            else:
                pick1315 = dict(cur)
                pick1315.update({"latest_date": (intraday.get(name) or {}).get("data_date") or dv_date,
                                 "picks": rows, "source": "daily_verification"})
    return {"top5": top5, "pick945": pick945, "pick1315": pick1315,
            "daily_verification": dv, "alpha": alpha}


def _input_sig(inputs: Dict[str, Any], observed: Dict[str, Any]) -> str:
    def slim_picks(rows):
        return [[_norm_code(x.get("code")), x.get("bucket"), _num(x.get("prob")), _num(x.get("score"))]
                for x in (rows or []) if isinstance(x, dict)]
    top5 = inputs.get("top5") or {}
    pred = _top5_pred(top5) or {}
    alpha = inputs.get("alpha") or {}
    payload = {
        "obs": {m: {d: [[r.get("code"), bool(r.get("hit")), round(float(r.get("ret") or 0), 3)]
                        for r in (rec.get("rows") or [])]
                    for d, rec in (observed.get(m) or {}).items()} for m in METHOD_ORDER},
        "top5": [pred.get("id"), pred.get("base_date"), pred.get("target_date"),
                 slim_picks(pred.get("picks")), slim_picks(pred.get("picks_main"))],
        "pick945": [(inputs.get("pick945") or {}).get("latest_date"),
                    slim_picks((inputs.get("pick945") or {}).get("picks"))],
        "pick1315": [(inputs.get("pick1315") or {}).get("latest_date"),
                     slim_picks((inputs.get("pick1315") or {}).get("picks"))],
        "alpha": [alpha.get("date"),
                  [[_norm_code(x.get("code")), x.get("lbc"), x.get("bucket_name"), _num(x.get("prob"))]
                   for x in (alpha.get("holds") or [])],
                  [[_norm_code(x.get("code")), x.get("lbc"), x.get("bucket_name"), _num(x.get("prob"))]
                   for x in (alpha.get("watch") or [])]],
    }
    return _sha(payload)


def _build(now: Optional[_dt.datetime] = None, cloud_get_fn=None,
           old: Optional[Dict[str, Any]] = None) -> Tuple[Dict[str, Any], str]:
    n = _now(now)
    inputs = _load_inputs(cloud_get_fn)
    new_obs = _top5_observed(inputs.get("top5"))
    _top5_from_dv(inputs.get("daily_verification"), inputs.get("top5"), new_obs)
    for m, days in _pick_observed(inputs.get("daily_verification")).items():
        new_obs.setdefault(m, {}).update(days)
    new_obs.update(_alpha_observed(inputs.get("alpha")))
    observed = _merge_observed(old, new_obs)
    all_dates = sorted({d for m in METHOD_ORDER for d in (observed.get(m) or {})})
    generation = _generation(all_dates)
    window_dates = generation["window_dates"]

    summaries: Dict[str, Any] = {}
    genes: Dict[str, Dict[str, Any]] = {}
    for m in METHOD_ORDER:
        sm = _method_summary(m, observed, window_dates)
        summaries[m] = sm
        genes[m] = _learn_gene(sm["rows"])

    # 当前参考组
    groups: Dict[str, Any] = {}
    pred = _top5_pred(inputs.get("top5"))
    if pred:
        for m in ("top5_all", "top5_main"):
            groups[m] = _top5_group(pred, m, genes[m])
    else:
        for m in ("top5_all", "top5_main"):
            groups[m] = _pack_group(m, [], [], genes[m], {"note": "暂无主五股当日预测"})
    for m in ("pick945", "pick1315"):
        groups[m] = _pick_group(m, inputs, genes[m])
    groups["alpha"] = _alpha_group(inputs, genes["alpha"])

    # 组内方法与历史指标挂接
    for m in METHOD_ORDER:
        sm = summaries[m]
        gm = genes[m]
        groups[m].update({
            "verified_days": sm["verified_days"], "samples": sm["samples"],
            "hit_rate": sm["hit_rate"], "avg_ret": sm["avg_ret"],
            "latest_verified_date": sm["latest_verified_date"],
            "gene_model": {k: gm.get(k) for k in (
                "train_n", "train_hit", "train_periods", "train_hit_rate", "train_avg_ret",
                "train_target_min", "train_target_max", "warmup", "mode", "rules", "rule_count",
                "sig", "rsi", "params", "note", "feature_stats")},
        })

    methods_out: Dict[str, Any] = {}
    for m in METHOD_ORDER:
        r = summaries[m]["rows"]
        methods_out[m] = {
            **{k: summaries[m].get(k) for k in (
                "method", "verified_days", "window_days", "samples", "hit", "hit_rate", "avg_ret",
                "latest_verified_date", "objective", "objective_label")},
            "label": METHODS[m]["label"], "short": METHODS[m]["short"],
            "count": METHODS[m]["count"], "basis": METHODS[m]["basis"],
            "gene_model": {k: genes[m].get(k) for k in (
                "train_n", "train_hit", "train_periods", "train_hit_rate", "train_avg_ret",
                "train_target_min", "train_target_max", "warmup", "mode", "rules", "rule_count",
                "sig", "rsi", "params", "note", "feature_stats")},
            "daily": [{"date": d, "n": len((observed.get(m) or {})[d].get("rows") or []),
                       "hit": sum(1 for x in ((observed.get(m) or {})[d].get("rows") or []) if x.get("hit"))}
                      for d in sorted(observed.get(m) or {})],
        }

    comparison = _comparison(observed, summaries)

    # 升级记录：代数变化 / 规则签名变化
    log = list((old or {}).get("upgrade_log") or [])
    old_methods = (old or {}).get("methods") or {}
    old_gen = ((old or {}).get("generation") or {}).get("id")
    if old_gen and old_gen != generation["id"]:
        log.append({"at": _iso(n), "type": "generation_upgrade", "from": old_gen,
                    "to": generation["id"], "verified_days": generation["verified_days"],
                    "window_from": generation.get("window_from"), "window_to": generation.get("window_to"),
                    "note": "满 %d 个验证日自动进位；按最近 %d 个验证日样本重学命中基因"
                            % (GEN_DAYS, GEN_DAYS)})
    elif old:
        for m in METHOD_ORDER:
            om = old_methods.get(m) or {}
            og = om.get("gene_model") or {}
            ng = genes[m]
            if (og.get("sig") or "") != (ng.get("sig") or ""):
                log.append({"at": _iso(n), "type": "auto_relearn", "method": m,
                            "label": METHODS[m]["label"],
                            "from_sig": og.get("sig"), "to_sig": ng.get("sig"),
                            "rules": ng.get("rule_count", 0), "samples": ng.get("train_n", 0),
                            "hit_rate": ng.get("train_hit_rate"),
                            "note": "新到期样本回填后自动重学规则/权重（同一代内优化）"
                                    if (old_gen == generation["id"]) else "随代数升级重学"})
    log = log[-20:]

    body = {
        "schema": SCHEMA,
        "title": "AI命中规律参考组 · 10日一组自动升级",
        "generated_at": _iso(n),
        "window_days": GEN_DAYS,
        "generation": generation,
        "methods": methods_out,
        "groups": groups,
        "comparison": comparison,
        "observed": observed,
        "upgrade_log": log,
        "policy": {
            "reference_only": True,
            "replace_main": False,
            "same_count_required": True,
            "auto_upgrade_days": GEN_DAYS,
            "min_train": MIN_TRAIN,
            "objective": "绝不补造命中或基因；未到期/样本不足明确标气泡待核验/预热期",
            "no_future": "只用已验证到期真实结果训练；规则不参与历史主组重写",
            "order": "参考组综合分=0.6×同法基础分归一分+0.4×基因加权命中率；无启用基因时按基础分同法复选",
        },
        "note": ("本模型只做参考组与命中统计观察：不替换主组、不补位、不改变主模型权重与排序；"
                 "AI 规律每 10 个已验证交易日为一组自动升级，每日用最近 10 个验证日真实命中样本重学；"
                 "样本不足法定门槛时标预热期，不启用统计基因；历史命中不等于未来表现，不构成投资建议。"),
    }
    sig = _input_sig(inputs, observed)
    body["input_sig"] = sig
    return body, sig


def ensure(now: Optional[_dt.datetime] = None, cloud_get_fn=None,
           force: bool = False) -> Dict[str, Any]:
    """构建并原子落盘；输入签名一致且非 force 时直接复用（幂等）。"""
    with _LOCK:
        old = load_model()
        body, sig = _build(now=now, cloud_get_fn=cloud_get_fn, old=old)
        if old and not force and old.get("input_sig") == sig and old.get("schema") == SCHEMA:
            return old
        # 保留 old 的幂等时间戳（内容未变时）
        os.makedirs(DATA_DIR, exist_ok=True)
        aio.atomic_write_json(OUT, body, indent=2)
        return body


def tick(cloud_get_fn=None, now: Optional[_dt.datetime] = None) -> None:
    """后台调度节流刷新（默认 120s）。"""
    t = time.time()
    if t - _TICK["t"] < TICK_EVERY:
        return
    _TICK["t"] = t
    try:
        ensure(now=now, cloud_get_fn=cloud_get_fn)
    except Exception:
        pass


def overview(model: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """给 /api/ext/session 等使用的轻量摘要。"""
    m = model if model is not None else load_model()
    if not m:
        return {"ok": False, "note": "hit_gene 模型尚未构建"}
    gen = m.get("generation") or {}
    return {
        "ok": True, "schema": m.get("schema"), "generated_at": m.get("generated_at"),
        "window_days": m.get("window_days"),
        "generation": {"id": gen.get("id"), "day_in_gen": gen.get("day_in_gen"),
                       "capacity": gen.get("capacity"), "verified_days": gen.get("verified_days"),
                       "remaining_days": gen.get("remaining_days")},
        "methods": {k: {"label": v.get("label"), "verified_days": v.get("verified_days"),
                        "samples": v.get("samples"), "hit_rate": v.get("hit_rate"),
                        "rule_count": (v.get("gene_model") or {}).get("rule_count", 0),
                        "warmup": (v.get("gene_model") or {}).get("warmup", True)}
                    for k, v in (m.get("methods") or {}).items()},
        "groups": {k: {"main_count": v.get("main_count"), "reference_count": v.get("reference_count"),
                       "same_count": v.get("same_count")} for k, v in (m.get("groups") or {}).items()},
        "upgrade_count": len(m.get("upgrade_log") or []),
    }


# ---------------------------------------------------------------------------
# 自检（合成样本验证 10 日分组与自动升级 + 本机真实数据同数量断言；不写生产文件）
# ---------------------------------------------------------------------------
def self_test() -> None:
    # 1) 合成 21 个验证日，每日 5 条；vr 高/amp 低时命中，验证规则学习与 10 日分组进位
    syn: List[Dict[str, Any]] = []
    dates = [(_dt.date(2026, 11, 2) + _dt.timedelta(days=i)).isoformat() for i in range(21)]
    for di, d in enumerate(dates):
        for j in range(5):
            vr = 1.0 + j * 1.1
            amp = 16.0 - j * 2.2
            hit = bool(vr >= 3.0 and amp <= 12.0 and (di + j) % 4 != 0)
            syn.append({"date": d, "code": "%06d" % (j + 1), "hit": hit, "ret": (2.0 if hit else -1.0),
                        "feat": {"vr": vr, "amp": amp, "prob_pct": 50.0 + j * 3}})
    gm = _learn_gene(syn[:50])  # 前 10 日
    assert gm["train_n"] == 50 and gm["warmup"] is False, gm
    assert any(r["k"] == "vr" and r["op"] == ">=" for r in gm["rules"]), gm["rules"]
    g9 = _generation(dates[:9])
    assert g9["id"] == "G1" and g9["day_in_gen"] == 9 and g9["remaining_days"] == 1, g9
    g10 = _generation(dates[:10])
    assert g10["id"] == "G1" and g10["day_in_gen"] == 10 and g10["complete"] is True, g10
    g11 = _generation(dates[:11])
    assert g11["id"] == "G2" and g11["day_in_gen"] == 1, g11
    g21 = _generation(dates[:21])
    assert g21["id"] == "G3" and g21["day_in_gen"] == 1, g21
    # 权重随样本收缩且非负
    assert all(float(r["weight"]) > 0 for r in gm["rules"]), gm["rules"]
    # 基因评估：满足高量比/低振幅应命中
    ev_ok = _eval_gene({"vr": 4.0, "amp": 8.0}, None, None, gm["rules"])
    ev_no = _eval_gene({"vr": 1.0, "amp": 18.0}, None, None, gm["rules"])
    assert ev_ok["gene_score"] is not None and ev_no["gene_score"] is not None
    assert ev_ok["gene_score"] > ev_no["gene_score"], (ev_ok, ev_no)

    # 2) 本机真实数据（不写盘）：5 类方法都有同数量参考组，且时间窗口 10 日内
    body, _sig = _build(old=None)
    for m in METHOD_ORDER:
        g = body["groups"][m]
        assert g["main_count"] > 0 and g["reference_count"] == g["main_count"], (m, g["main_count"], g["reference_count"])
        assert g["same_count"] is True, m
        assert len({c["code"] for c in g["reference"]}) == g["reference_count"], m
    assert 1 <= body["groups"]["top5_all"]["main_count"] <= 5
    assert 1 <= body["groups"]["top5_main"]["main_count"] <= 5
    assert body["groups"]["pick945"]["main_count"] == 5
    assert body["groups"]["alpha"]["main_count"] == 3
    assert body["generation"]["capacity"] == GEN_DAYS
    assert body["comparison"]["rows"] and len(body["comparison"]["rows"]) <= GEN_DAYS
    assert isinstance(body["upgrade_log"], list)
    # 06 当前无已核验历史 → 预热期，不启用统计基因（不臆造）
    assert body["methods"]["alpha"]["samples"] == 0 and body["methods"]["alpha"]["gene_model"]["warmup"] is True
    print("hit_gene self-test OK: 10-day generations + synthetic gene learning + 5 methods same-count reference")


if __name__ == "__main__":
    import sys
    if "--self-test" in sys.argv:
        self_test()
    else:
        m = ensure()
        print(json.dumps(overview(m), ensure_ascii=False, indent=2))
