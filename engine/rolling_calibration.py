#!/usr/bin/env python3
"""按真实逐日影子滚动重拟合概率校准表——旁路只读，纯标准库，无网络无副作用。

口径唯一：next_open_to_close_up（up_la / ret_la，剔次日一字板）。
  - 只消费已结算（target_date <= 当日）的真实逐日影子；
  - 严格口径审计，拒绝旧收盘口径、口径缺失且有核验冲突、不可成交样本；
  - 滚动窗口（默认最近 60 交易日，0 表示扩展窗口）内做 PAVA 保序 + 收缩；
  - 门槛保护：不足 20 日 / 100 观测、桶数不足、Brier 恶化或单调性失败时
    status=hold_previous，绝不覆盖既有校准表；
  - 通过时原子替换目标文件，并保留 history 版本化拟合记录。

用法：
  python3 rolling_calibration.py --self-test
  python3 rolling_calibration.py --fit --shadow <top5_log.json> --out <probability_calibration.json>
  python3 rolling_calibration.py --fit --shadow <top5_log.json> --out <cal.json> --dry-run
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent))
from prediction_governance import brier_decomposition, isotonic_apply, isotonic_fit  # noqa: E402

OBJECTIVE = "next_open_to_close_up"
DEFAULT_GATE = {
    "window_days": 60,          # 0 = 扩展窗口（全部已结算影子）
    "min_days": 20,             # 8.1 准入门槛
    "min_obs": 100,
    "min_buckets": 3,
    "prior_strength": 100.0,
    "brier_tol": 1e-6,          # 校准后 Brier 允许的最大恶化容差
}
TZ_SH = dt.timezone(dt.timedelta(hours=8))


def now_iso() -> str:
    return dt.datetime.now(TZ_SH).isoformat(timespec="seconds")


def _truthy(v: Any) -> bool:
    return v is True or str(v).lower() in {"true", "1", "yes"}


def _objective_of(rec: Dict[str, Any]) -> Optional[str]:
    obj = rec.get("objective")
    if isinstance(obj, dict):
        return obj.get("name")
    return obj if isinstance(obj, str) else None


def _conflict_legacy(rec: Dict[str, Any]) -> bool:
    """旧口径记录若带矛盾核验结果，视为不可信，禁止进入校准。"""
    om = rec.get("outcome_main") or {}
    pv = rec.get("price_verified") or {}
    h1, h2 = om.get("hit_rate"), pv.get("hit_rate")
    return (h1 is not None and h2 is not None and abs(float(h1) - float(h2)) > 0.05)


def _extract_prediction(rec: Dict[str, Any], x_field: str = "prob") -> tuple[List[Dict[str, Any]], List[str], List[str]]:
    """从单条 top5_log.prediction 提取合规逐股结算观测。返回 (合规行, 致命拒绝原因, 逐股跳过统计)。"""
    obj = _objective_of(rec)
    skipped: List[str] = []
    if obj is not None and obj != OBJECTIVE:
        return [], [f"objective_mismatch:{obj}"], skipped
    if obj is None:
        if _conflict_legacy(rec):
            return [], ["objective_missing_and_verification_conflict"], skipped
        # 口径缺失但无冲突的旧记录默认不纳入，避免混算
        return [], ["objective_missing"], skipped
    om = rec.get("outcome_main") or {}
    rows = om.get("picks_result") or []
    target = rec.get("target_date") or om.get("date")
    if not target:
        return [], ["target_date_missing"], skipped
    picks = []
    for x in rows:
        if x.get("is_oneword") or x.get("tradable") is False:
            skipped.append("oneword_or_untradable_skipped")
            continue
        prob = x.get(x_field)
        up = x.get("up_la") if x.get("up_la") is not None else x.get("up")
        if prob is None or up is None:
            skipped.append("missing_prob_or_outcome")
            continue
        picks.append({
            "date": str(target),
            "code": str(x.get("code", "")),
            "prob": float(prob),
            "up": int(_truthy(up)),
        })
    return picks, [], skipped


def load_shadow_panel(path: str | Path, allow_legacy: bool = False, x_field: str = "prob") -> Dict[str, Any]:
    """加载真实逐日影子，支持 top5_log.json / 逐日数组 / 逐日影子目录。"""
    p = Path(path)
    if p.is_dir():
        files = sorted(list(p.glob("shadow_*.json")) + list(p.glob("context_*.json")))
        raw: List[Dict[str, Any]] = []
        for f in files:
            d = json.loads(f.read_text(encoding="utf-8"))
            raw.extend(d if isinstance(d, list) else d.get("predictions") or d.get("items") or [d])
    else:
        d = json.loads(p.read_text(encoding="utf-8"))
        raw = d if isinstance(d, list) else d.get("predictions") or d.get("items") or [d]

    rows: List[Dict[str, Any]] = []
    rejected: Dict[str, int] = {}
    seen = set()
    for rec in raw:
        if not isinstance(rec, dict):
            continue
        picks, fatal, skipped = _extract_prediction(rec, x_field=x_field)
        if allow_legacy and fatal == ["objective_missing"]:
            # 仅显式允许时才纳入口径缺失但无冲突的 legacy 记录
            om = rec.get("outcome_main") or {}
            target = rec.get("target_date")
            if target:
                picks = [{"date": str(target), "code": str(x.get("code", "")),
                          "prob": float(x["prob"]), "up": int(_truthy(x["up"]))}
                         for x in (om.get("picks_result") or [])
                         if x.get("prob") is not None and x.get("up") is not None]
                fatal = []
        for r in skipped:
            rejected[r] = rejected.get(r, 0) + 1
        if fatal:
            for r in fatal:
                rejected[r] = rejected.get(r, 0) + 1
            continue
        for x in picks:
            key = (x["date"], x["code"])
            if key in seen:
                rejected.setdefault("duplicate_date_code", 0)
                rejected["duplicate_date_code"] += 1
                continue
            seen.add(key)
            rows.append(x)
    rows.sort(key=lambda r: (r["date"], r["code"]))
    return {"rows": rows, "rejected": rejected, "source": str(p)}


def rolling_window(rows: Sequence[Dict[str, Any]], window_days: int) -> List[Dict[str, Any]]:
    """严格按结算日升序取最近 window_days 个交易日（0=扩展窗口）；防前视。"""
    if window_days <= 0:
        return list(rows)
    dates = sorted({r["date"] for r in rows})
    keep = set(dates[-window_days:])
    return [r for r in rows if r["date"] in keep]


def fit_rolling(rows: Sequence[Dict[str, Any]], gate: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """在窗口样本上拟合 PAVA 校准表并做门槛与质量校验。"""
    g = {**DEFAULT_GATE, **(gate or {})}
    win = rolling_window(rows, g["window_days"])
    days = sorted({r["date"] for r in win})
    probs = [r["prob"] for r in win]
    outs = [r["up"] for r in win]
    raw = brier_decomposition(probs, outs) if probs else None
    table = isotonic_fit(probs, outs, prior_strength=g["prior_strength"]) if probs else []
    cal = [isotonic_apply(p, table) for p in probs] if table else []
    fit = brier_decomposition(cal, outs) if cal else None
    mono = all(table[i]["p"] <= table[i + 1]["p"] + 1e-9 for i in range(len(table) - 1))
    checks = {
        "min_days": (len(days) >= g["min_days"]),
        "min_obs": (len(win) >= g["min_obs"]),
        "min_buckets": (len(table) >= g["min_buckets"]),
        "monotonic": mono,
        "brier_not_worse": bool(raw and fit and fit["brier"] <= raw["brier"] + g["brier_tol"]),
    }
    return {
        "admissible": all(checks.values()),
        "checks": checks,
        "days": len(days),
        "observations": len(win),
        "date_range": [days[0], days[-1]] if days else None,
        "table": table,
        "metrics": ({
            "brier_raw": round(raw["brier"], 6),
            "brier_calibrated": round(fit["brier"], 6),
            "reliability_raw": round(raw["reliability"], 6),
            "reliability_calibrated": round(fit["reliability"], 6),
            "resolution": round(raw["resolution"], 6),
            "uncertainty": round(raw["uncertainty"], 6),
            "base_rate": round(raw["base_rate"], 6),
            "overconfidence_pp": round(raw["overconfidence_pp"], 3),
        } if raw and fit else {}),
    }


def refit(shadow: str | Path, out: str | Path, gate: Optional[Dict[str, Any]] = None,
          dry_run: bool = False, allow_legacy: bool = False, x_field: str = "prob") -> Dict[str, Any]:
    """按真实逐日影子滚动重拟合；未过门槛或 x 尺度不一致时保留原表不覆盖。"""
    panel = load_shadow_panel(shadow, allow_legacy=allow_legacy, x_field=x_field)
    res = fit_rolling(panel["rows"], gate)
    g = {**DEFAULT_GATE, **(gate or {})}
    outp = Path(out)
    now = now_iso()
    prev: Dict[str, Any] = {}
    if outp.exists():
        try:
            prev = json.loads(outp.read_text(encoding="utf-8"))
        except Exception:
            prev = {}
    prev_x = prev.get("x_field") or ("prob" if prev.get("scope") == "active_pool_self_eval_only" else None)
    x_match = bool(prev_x is None or prev_x == x_field)
    res["checks"]["x_field_match"] = x_match
    res["admissible"] = bool(res["admissible"] and x_match)

    status = "refitted" if res["admissible"] else "hold_previous"
    history = list(prev.get("history") or [])
    history.append({
        "at": now,
        "status": status,
        "source": panel["source"],
        "x_field": x_field,
        "previous_x_field": prev_x,
        "days": res["days"],
        "observations": res["observations"],
        "date_range": res["date_range"],
        "checks": res["checks"],
        "rejected": panel["rejected"],
        "brier_raw": res["metrics"].get("brier_raw"),
        "brier_calibrated": res["metrics"].get("brier_calibrated"),
    })

    result = {
        "status": status,
        "dry_run": dry_run,
        "objective": OBJECTIVE,
        "x_field": x_field,
        "previous_x_field": prev_x,
        "generated_at": now,
        "window_days": g["window_days"],
        "gate": g,
        "fit": res,
        "rejected": panel["rejected"],
        "history_tail": history[-1],
    }

    if res["admissible"] and not dry_run:
        payload = {
            "version": "1.1",
            "objective": OBJECTIVE,
            "method": "rolling_pava_isotonic_with_shrinkage",
            "x_field": x_field,
            "prior_strength": g["prior_strength"],
            "generated_at": now,
            "data_date": res["date_range"][-1],
            "source": panel["source"],
            "scope": "real_daily_shadow",
            "sample": {"days": res["days"], "observations": res["observations"],
                       "date_range": res["date_range"]},
            "base_rate": res["metrics"]["base_rate"],
            "table": res["table"],
            "metrics": res["metrics"],
            "rolling": {
                "x_field": x_field,
                "window_days": g["window_days"],
                "gate": g,
                "last_status": status,
                "last_fit_at": now,
                "rejected_last": panel["rejected"],
            },
            "usage": "按真实逐日影子滚动重拟合的活跃池上涨率标定；仅修数值可信度、不参与排序、不改四因子权重；与44.6万全市场低吸面板既有prob_calibrated不混用。",
            "do_not_use": ["score_as_probability", "intraday_high_hit", "close_to_next_close"],
            "history": history[-30:],
        }
        fd, tmp = tempfile.mkstemp(prefix=".cal-", suffix=".json", dir=str(outp.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            os.replace(tmp, outp)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
    return result


def _synth_rows(n_days: int = 30, per_day: int = 10) -> List[Dict[str, Any]]:
    rows = []
    for d in range(n_days):
        date = (dt.date(2026, 1, 1) + dt.timedelta(days=d)).isoformat()
        for k in range(per_day):
            p = 0.55 + 0.01 * (k % 8)
            rows.append({"date": date, "code": f"{k:06d}", "prob": p, "up": int((d + k) % 2 == 0)})
    return rows


def self_test() -> int:
    rows = _synth_rows()
    assert len({r["date"] for r in rows}) == 30
    # 窗口截断
    w = rolling_window(rows, 10)
    assert len({r["date"] for r in w}) == 10
    assert rolling_window(rows, 0) == rows
    # 门槛通过
    r = fit_rolling(rows, {"window_days": 25, "min_days": 20, "min_obs": 100})
    assert r["admissible"] and r["days"] == 25 and r["observations"] == 250, r
    assert all(r["table"][i]["p"] <= r["table"][i + 1]["p"] + 1e-9
               for i in range(len(r["table"]) - 1))
    # 小样本触发保护
    r2 = fit_rolling(rows[:10], {"window_days": 0, "min_days": 20, "min_obs": 100})
    assert (not r2["admissible"]) and (not r2["checks"]["min_days"])
    # 口径审计：拒绝旧口径、缺失口径、冲突 legacy、一字板
    fake = {
        "predictions": [
            {"objective": "close_to_next_close", "target_date": "2026-12-14",
             "outcome_main": {"picks_result": [{"code": "1", "prob": 0.6, "up": True}]}},
            {"target_date": "2026-12-15", "outcome_main": {
                "hit_rate": 0.8, "picks_result": [{"code": "1", "prob": 0.6, "up": True}]},
             "price_verified": {"hit_rate": 0.4}},
            {"objective": OBJECTIVE, "target_date": "2026-12-16",
             "outcome_main": {"picks_result": [
                 {"code": "1", "prob": 0.6, "prob_calibrated": 0.51, "up": True},
                 {"code": "2", "prob": 0.62, "up": False, "is_oneword": True}]}},
        ]
    }
    import tempfile
    with tempfile.TemporaryDirectory() as td:
        sp = Path(td) / "shadow.json"
        sp.write_text(json.dumps(fake), encoding="utf-8")
        panel = load_shadow_panel(sp)
        assert len(panel["rows"]) == 1 and panel["rows"][0]["date"] == "2026-12-16"
        assert "objective_mismatch:close_to_next_close" in panel["rejected"]
        assert "objective_missing_and_verification_conflict" in panel["rejected"]
        assert "oneword_or_untradable_skipped" in panel["rejected"]
        # 未达门槛时 hold_previous 且不覆盖原文件
        cp = Path(td) / "cal.json"
        cp.write_text(json.dumps({"version": "1.0", "table": [{"x": 0.6, "p": 0.5, "n": 1}]}), encoding="utf-8")
        rr = refit(sp, cp, {"min_days": 20, "min_obs": 100})
        assert rr["status"] == "hold_previous"
        assert json.loads(cp.read_text(encoding="utf-8"))["version"] == "1.0"
        # 门槛放宽后可原子写
        rr2 = refit(sp, cp, {"min_days": 1, "min_obs": 1, "min_buckets": 1})
        assert rr2["status"] == "refitted"
        after = json.loads(cp.read_text(encoding="utf-8"))
        assert after["objective"] == OBJECTIVE and after["scope"] == "real_daily_shadow"
        assert after["x_field"] == "prob" and after["history"][-1]["status"] == "refitted"
        # x 尺度不一致时禁止覆盖既有表
        rr3 = refit(sp, cp, {"min_days": 1, "min_obs": 1, "min_buckets": 1},
                    x_field="prob_calibrated")
        assert rr3["status"] == "hold_previous" and not rr3["fit"]["checks"]["x_field_match"]
        assert json.loads(cp.read_text(encoding="utf-8"))["x_field"] == "prob"
    return 13


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--self-test", action="store_true")
    ap.add_argument("--fit", action="store_true")
    ap.add_argument("--shadow", metavar="PATH")
    ap.add_argument("--out", metavar="PATH")
    ap.add_argument("--window-days", type=int, default=DEFAULT_GATE["window_days"])
    ap.add_argument("--min-days", type=int, default=DEFAULT_GATE["min_days"])
    ap.add_argument("--min-obs", type=int, default=DEFAULT_GATE["min_obs"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--allow-legacy", action="store_true")
    ap.add_argument("--x-field", choices=["prob", "prob_calibrated"], default="prob")
    a = ap.parse_args()
    if a.self_test:
        print(f"SELF-TEST OK: {self_test()} groups")
        return
    if not a.fit or not a.shadow or not a.out:
        ap.error("need --self-test or --fit --shadow <path> --out <path>")
    gate = {"window_days": a.window_days, "min_days": a.min_days, "min_obs": a.min_obs}
    res = refit(a.shadow, a.out, gate, dry_run=a.dry_run,
                allow_legacy=a.allow_legacy, x_field=a.x_field)
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
