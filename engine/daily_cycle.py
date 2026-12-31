# -*- coding: utf-8 -*-
"""
每日选出 → 隔天核验闭环守护（2026-12-23）

职责边界（不造假、不冒充）：
  1) 核验用真实行情：腾讯行情批量取 T 日 open / prev_close / close / high / low，
     按平台主口径 next_open_to_close_up（次日开盘买→次日收盘，剔一字板）逐只核算；
     旧口径 close_to_next_close 仅留档对照。
  2) 当日选出：检查 09:45 / 13:15 / 每日五股是否在规定时点后产出当日新一期；
     上游未产出只标 missing_upstream 并告警，绝不补造名单、绝不拿上一期冒充。
  3) 幂等 + 原子落盘：结果写 snapshot/data/daily_verification.json，
     不写入版本化只读镜像目录，因此不影响 manifest 的 sha256 门禁。
  4) 后台调度线程：交易日 09:52 / 13:22 / 15:12 自动执行；启动时若已过最后时点
     且当天未核验，立即补跑一次。
"""
import json
import os
import re
import time
import datetime as dt
from typing import Any, Dict, List, Optional

import requests

try:
    from engine import atomic_io as aio
except ImportError:  # 允许直接以脚本运行本模块
    import atomic_io as aio

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAP = os.path.join(BASE_DIR, "snapshot")
DATA_DIR = os.path.join(SNAP, "data")
OUT = os.path.join(DATA_DIR, "daily_verification.json")
TZ8 = dt.timezone(dt.timedelta(hours=8))
QUOTE_API = "https://qt.gtimg.cn/q="

# 交易日历与 server.py 完全同一份（2026）
CN_HOLIDAYS = {
    '2026-01-01', '2026-01-02',
    '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-23',
    '2026-04-06', '2026-05-01', '2026-05-04', '2026-05-05', '2026-06-19', '2026-09-25',
    '2026-10-01', '2026-10-02', '2026-10-05', '2026-10-06', '2026-10-07',
    '2026-01-04', '2026-02-14', '2026-02-28', '2026-05-09', '2026-09-20', '2026-10-10',
    '2027-01-01',
}

# 时点守护：时点过后 N 分钟检查当日产出
CHECKPOINTS = (
    ("pick945", 9 * 60 + 52, "data/pick945.json", "09:45 盘前 AI 选股"),
    ("pick1315", 13 * 60 + 22, "data/pick1315.json", "13:15 午后 AI 选股"),
    ("top5", 15 * 60 + 12, "data/top5_log.json", "每日五股（收盘定格）"),
)


def bj_now() -> dt.datetime:
    return dt.datetime.now(TZ8)


def is_trading_day(s: str) -> bool:
    d = dt.date.fromisoformat(s[:10])
    return d.weekday() < 5 and s[:10] not in CN_HOLIDAYS


def shift_day(s: str, delta: int) -> str:
    return (dt.date.fromisoformat(s[:10]) + dt.timedelta(days=delta)).isoformat()


def prev_trading_day(s: str) -> str:
    x = shift_day(s, -1)
    for _ in range(40):
        if is_trading_day(x):
            return x
        x = shift_day(x, -1)
    return x


def norm_symbol(code: str) -> str:
    """000066 / sz000066 / sh603307 -> sz000066 / sh603307。"""
    c = str(code or "").strip().lower()
    if c.startswith(("sz", "sh", "bj")):
        return c
    if c.startswith("6"):
        return "sh" + c
    if c.startswith(("0", "3")):
        return "sz" + c
    if c.startswith(("8", "4", "9")):
        return "bj" + c
    return c


def fetch_quotes(codes: List[str], timeout: float = 6.0) -> Dict[str, Dict[str, Any]]:
    """腾讯行情批量拉取当日真实 OHLC；返回 {symbol: {...}}。"""
    syms = sorted({norm_symbol(c) for c in codes if norm_symbol(c)})
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(syms), 50):
        batch = syms[i:i + 50]
        try:
            r = requests.get(QUOTE_API + ",".join(batch), timeout=timeout,
                             headers={"User-Agent": "Mozilla/5.0"})
            r.raise_for_status()
            text = r.content.decode("gbk", "ignore")
        except Exception:
            continue
        for line in text.strip().split(";"):
            m = re.match(r'v_(\w+)="([^"]+)"', line.strip())
            if not m:
                continue
            f = m.group(2).split("~")
            if len(f) < 36:
                continue
            try:
                out[m.group(1)] = {
                    "name": f[1], "code": f[2],
                    "close": float(f[3]), "prev_close": float(f[4]),
                    "open": float(f[5]), "quote_time": f[30],
                    "change": float(f[31]), "pct": float(f[32]),
                    "high": float(f[33]), "low": float(f[34]),
                }
            except ValueError:
                continue
    return out


def is_yiziban(q: Dict[str, Any]) -> bool:
    """次日开盘即一字涨停（买不到），按既定口径剔除。"""
    try:
        flat = (abs(q["open"] - q["high"]) < 1e-6 and abs(q["low"] - q["high"]) < 1e-6)
        return flat and q["pct"] >= 9.5
    except Exception:
        return False


def verify_item(pick: Dict[str, Any], q: Dict[str, Any]) -> Dict[str, Any]:
    """按主口径 next_open_to_close_up 核算单只；旧口径仅留档。"""
    sym = norm_symbol(pick.get("symbol") or pick.get("code"))
    base = pick.get("base_close") or pick.get("base_price") or pick.get("price_at_pick")
    row: Dict[str, Any] = {
        "code": pick.get("code"), "symbol": sym, "name": pick.get("name"),
        "base_close": base, "excluded_yiziban": False, "hit": None,
        "ret_la": None, "ret_old": None, "status": "missing_quote",
    }
    if not q:
        return row
    row.update({"open": q["open"], "close": q["close"], "prev_close": q["prev_close"],
                "quote_time": q["quote_time"], "quote_date": q["quote_time"][:8]})
    # 盘前/未开盘行情 open=0：不得除零，也不得把 0 当有效开盘价核算低吸口径
    if q["open"] <= 0 or q["close"] <= 0:
        row["status"] = "pre_open_no_trade"
        return row
    if is_yiziban(q):
        row["excluded_yiziban"] = True
        row["status"] = "excluded_yiziban"
        return row
    ret_la = (q["close"] / q["open"] - 1.0) * 100.0
    ret_old = ((q["close"] / q["prev_close"] - 1.0) * 100.0
               if q["prev_close"] > 0 else None)
    row.update({"ret_la": round(ret_la, 4),
                "ret_old": (round(ret_old, 4) if ret_old is not None else None),
                "hit": bool(ret_la > 0), "status": "ok",
                "base_close_match": (abs(base - q["prev_close"]) < 0.02) if base else None})
    return row


def summarize(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    valid = [r for r in rows if r["status"] == "ok" and r.get("ret_la") is not None]
    hits = sum(1 for r in valid if r["hit"])
    return {
        "n": len(valid),
        "hit": hits,
        "hit_rate": round(hits / len(valid), 4) if valid else None,
        "avg_return_la": round(sum(r["ret_la"] for r in valid) / len(valid), 4) if valid else None,
        "avg_return_old": round(sum(r["ret_old"] for r in valid) / len(valid), 4) if valid else None,
        "excluded_yiziban": sum(1 for r in rows if r.get("excluded_yiziban")),
        "missing_quote": sum(1 for r in rows if r.get("status") == "missing_quote"),
    }


def _read_data(cloud_get_fn, path: str) -> Optional[Dict[str, Any]]:
    """云端优先读 JSON；不可达时读本地只读镜像（与实际网关同源）。"""
    if cloud_get_fn is not None:
        try:
            r = cloud_get_fn(path, timeout=5.0)
            if r.status_code == 200 and r.content[:1] == b"{":
                return r.json()
        except Exception:
            pass
    p = os.path.join(DATA_DIR, path[len("data/"):]) if path.startswith("data/") else None
    if p and os.path.isfile(p):
        try:
            return json.loads(open(p, encoding="utf-8").read())
        except Exception:
            return None
    return None


def check_gaps(cloud_get_fn, now: dt.datetime) -> List[Dict[str, Any]]:
    """交易日时点过后检查当日产出；未产出只如实标注，绝不补造。"""
    today = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    if not is_trading_day(today):
        return []
    gaps: List[Dict[str, Any]] = []
    for key, due, path, label in CHECKPOINTS:
        if hm < due:
            continue
        d = _read_data(cloud_get_fn, path)
        # 当日 09:45 / 13:15 由本地引擎写入 snapshot/autogen/（server.py 当日可写层优先），
        # 核验缺口须同源读取，避免把已落盘的当日两场次误报为缺失。
        if key in ("pick945", "pick1315"):
            _ag = os.path.join(SNAP, "autogen", key + ".json")
            if os.path.isfile(_ag):
                try:
                    _aj = json.loads(open(_ag, encoding="utf-8").read())
                    if _aj.get("latest_date") == today:
                        d = _aj
                except Exception:
                    pass
        if key == "top5":
            rows = ((d or {}).get("predictions") or [])
            latest = max((r.get("base_date") for r in rows if r.get("base_date")), default=None)
            ok = any(r.get("base_date") == today for r in rows)
        else:
            latest = (d or {}).get("latest_date")
            ok = (latest == today)
        if not ok:
            gaps.append({
                "key": key, "label": label, "expected_date": today,
                "last_date": latest, "status": "missing_upstream",
                "checked_minute": hm,
                "note": "时点已过但当日未生成：上游定时任务缺产出，平台拒绝把上一期内容当当前，也不补造名单。",
            })
    return gaps


def verify_top5(cloud_get_fn, target_date: str, quotes: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """核验 T-1 选出、T 日验证的每日五股（全A + 主板两口径）。"""
    log = _read_data(cloud_get_fn, "data/top5_log.json") or {}
    rec = None
    for p in (log.get("predictions") or []):
        if p.get("target_date") == target_date:
            rec = p
            break
    if rec is None:
        return {"status": "no_session", "target_date": target_date,
                "note": "截至核验时刻，未找到目标日为该日的选出期次。"}
    out: Dict[str, Any] = {
        "status": "ok", "session_id": rec.get("id"),
        "base_date": rec.get("base_date"), "target_date": rec.get("target_date"),
        "created_at": rec.get("created_at"),
        "objective": "next_open_to_close_up",
        "objective_label": "次日开盘买→次日收盘，剔次日一字板",
        "legacy_objective": "close_to_next_close（仅留档对照，不作验收）",
        "variants": {},
    }
    for label, key in (("allA", "picks"), ("main_board", "picks_main")):
        picks = rec.get(key) or []
        rows = [verify_item(p, quotes.get(norm_symbol(p.get("symbol") or p.get("code")))) for p in picks]
        out["variants"][label] = {"rows": rows, "summary": summarize(rows)}
    return out


def verify_intraday(cloud_get_fn, today: str, quotes: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """核验 09:45 / 13:15 当日时点选股：选出价 → 当日收盘（时点内口径）。"""
    out: Dict[str, Any] = {}
    for key, path, label in (("pick945", "data/pick945.json", "09:45 盘前 AI 选股"),
                             ("pick1315", "data/pick1315.json", "13:15 午后 AI 选股")):
        d = _read_data(cloud_get_fn, path) or {}
        latest = d.get("latest_date")
        picks = d.get("picks") or []
        if latest != today or not picks:
            out[key] = {"status": "missing_upstream", "label": label,
                        "expected_date": today, "last_date": latest,
                        "note": "今日该时点未生成选股快照，不补造、不拿上一期冒充。"}
            continue
        rows = []
        for p in picks:
            sym = norm_symbol(p.get("code"))
            q = quotes.get(sym)
            px = p.get("price_at_pick")
            row: Dict[str, Any] = {"code": p.get("code"), "name": p.get("name"),
                                   "bucket": p.get("bucket_name"), "prob": p.get("prob"),
                                   "price_at_pick": px, "status": "missing_quote"}
            if q and px:
                ret = (q["close"] / px - 1.0) * 100.0
                row.update({"close": q["close"], "quote_time": q["quote_time"],
                            "ret_pick_to_close": round(ret, 4), "hit": bool(ret > 0),
                            "status": "ok"})
            rows.append(row)
        valid = [r for r in rows if r["status"] == "ok"]
        out[key] = {
            "status": "ok", "label": label, "data_date": latest,
            "updated_at": d.get("updated_at"),
            "objective": "pick_to_close（选出价→当日收盘，时点内验证；隔天核验见次日）",
            "rows": rows,
            "summary": {
                "n": len(valid), "hit": sum(1 for r in valid if r["hit"]),
                "hit_rate": round(sum(1 for r in valid if r["hit"]) / len(valid), 4) if valid else None,
                "avg_return": round(sum(r["ret_pick_to_close"] for r in valid) / len(valid), 4) if valid else None,
            },
        }
    return out


def run(phase: Optional[Dict[str, Any]] = None, cloud_get_fn=None,
        force: bool = False, now: Optional[dt.datetime] = None) -> Dict[str, Any]:
    """幂等执行一次「当下选出检查 + 隔天核验」，原子落盘并返回报告。"""
    n = now or bj_now()
    today = n.date().isoformat()
    if not force and os.path.isfile(OUT):
        try:
            old = json.loads(open(OUT, encoding="utf-8").read())
            if old.get("verification_date") == today and old.get("quote_date") == today:
                old["gaps"] = check_gaps(cloud_get_fn, n)
                old["checked_at"] = n.isoformat(timespec="seconds")
                _write(old)
                return old
        except Exception:
            pass

    target_date = today if (is_trading_day(today) and (n.hour * 60 + n.minute) >= 15 * 60 + 10) \
        else prev_trading_day(today)
    # 收集待核验代码：T-1 选出（目标日=T）+ 当日两个时点选出
    log = _read_data(cloud_get_fn, "data/top5_log.json") or {}
    codes: List[str] = []
    for p in (log.get("predictions") or []):
        if p.get("target_date") == target_date:
            for k in ("picks", "picks_main"):
                codes += [x.get("symbol") or x.get("code") for x in (p.get(k) or [])]
    for path in ("data/pick945.json", "data/pick1315.json"):
        d = _read_data(cloud_get_fn, path) or {}
        if d.get("latest_date") == today:
            codes += [x.get("code") for x in (d.get("picks") or [])]
    quotes = fetch_quotes(codes) if codes else {}

    report: Dict[str, Any] = {
        "schema": "daily_selection_verification/v1",
        "ok": True,
        "checked_at": n.isoformat(timespec="seconds"),
        "verification_date": target_date,
        "quote_date": today,
        "quote_count": len(quotes),
        "objective": "next_open_to_close_up",
        "data_source": "腾讯行情真实 open/prev_close/close（仅核算，不改写历史预测）",
        "rule": "T-1 选出→T 日核验；T 日 09:45/13:15 选出→T 日收盘时点内验证；上游缺产出只告警不补造。",
        "gaps": check_gaps(cloud_get_fn, n),
        "top5": verify_top5(cloud_get_fn, target_date, quotes),
        "intraday": verify_intraday(cloud_get_fn, today, quotes),
    }
    _write(report)
    return report


def _write(obj: Dict[str, Any]) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    # M-22：统一走 atomic_io（唯一临时名 + fsync + 长度校验 + 重试）
    aio.atomic_write_json(OUT, obj, indent=2)


def load_report() -> Optional[Dict[str, Any]]:
    if not os.path.isfile(OUT):
        return None
    try:
        return json.loads(open(OUT, encoding="utf-8").read())
    except Exception:
        return None


def start_scheduler(cloud_get_fn=None, interval: float = 20.0) -> None:
    """后台守护线程：交易日 09:52 / 13:22 / 15:12 自动跑；启动时补跑。"""
    import threading

    def _loop():
        last_key = None
        open_check_day = None
        while True:
            try:
                now = bj_now()
                hm = now.hour * 60 + now.minute
                today = now.date().isoformat()
                # 开盘就立马核查：交易日 09:30 第一次强制核查，其后幂等刷新
                if is_trading_day(today) and hm >= 9 * 60 + 30 and open_check_day != today:
                    try:
                        import engine.open_check as open_check
                        open_check.run(now=now, force=True)
                        open_check_day = today
                    except Exception:
                        pass
                key = None
                if is_trading_day(today):
                    for name, due, _, _ in CHECKPOINTS:
                        if hm >= due:
                            key = today + "@" + name
                    # 启动时若已过最后时点，立即补跑一次（幂等）
                    if last_key is None and hm >= CHECKPOINTS[-1][1]:
                        run(now=now, cloud_get_fn=cloud_get_fn)
                        last_key = key
                    elif key and key != last_key:
                        run(now=now, cloud_get_fn=cloud_get_fn, force=True)
                        last_key = key
                # 参考组（影子层）：收盘后自动选出当日名单 + 到期（目标日收盘后）主口径核验（内部节流 20s）
                try:
                    import engine.ref_group as ref_group
                    ref_group.tick(cloud_get_fn=cloud_get_fn, now=now)
                except Exception:
                    pass
                # AI命中规律参考组：每 10 个验证日一组，自动重学命中基因并按日升级（内部节流 120s）
                try:
                    import engine.hit_gene as hit_gene
                    hit_gene.tick(cloud_get_fn=cloud_get_fn, now=now)
                except Exception:
                    pass
                # 自动回填 / 自动执行预测 / 自动核对内容更新（密钥热加载 · 失败冷却重试）
                try:
                    import engine.auto_guard as auto_guard
                    auto_guard.tick(now=now)
                except Exception:
                    pass
                # AI 预测影子层：候选就绪即跑（当日幂等 input_sig 缓存 · 预算护栏；AI_FORECAST_AUTO=0 可关闭）
                try:
                    import engine.ai_forecast as ai_forecast
                    ai_forecast.tick(now=now)
                except Exception:
                    pass
                # 06 连板选股当日本地引擎影子层：仅交易日盘中刷新，内部 60s 节流，不改核心定格
                try:
                    import engine.alpha_shadow as alpha_shadow
                    alpha_shadow.tick(now=now)
                except Exception:
                    pass
                # 禁止旧数据当新数据 + 数据自动重跑：开盘核查、时点缺失自动重跑
                try:
                    import engine.auto_rerun as auto_rerun
                    auto_rerun.tick(now=now)
                except Exception:
                    pass
                try:
                    import engine.open_check as open_check
                    open_check.run(now=now)
                except Exception:
                    pass
                # 日K形态旁路标注：收盘后基于真实日K全A扫描（幂等，不进入线上选池与概率）
                try:
                    import engine.pattern_daily as pattern_daily
                    pattern_daily.tick(now=now)
                except Exception:
                    pass
                # 日K缓存自动补缺：盘中缺当日 bar 时补齐一次，收盘后刷新定格（不改核心模型与定格哈希）
                try:
                    import engine.ref_kline as ref_kline
                    ref_kline.refresh_async_if_due()
                except Exception:
                    pass
                # 全平台个股 AI 模拟交易状态标签：交易日盘中每 120s 幂等刷新（旁路，不改核心概率）
                try:
                    import engine.ai_sim_tag as ai_sim_tag
                    ai_sim_tag.tick(now=now)
                except Exception:
                    pass
            except Exception:
                pass
            time.sleep(interval)

    t = threading.Thread(target=_loop, name="daily-cycle", daemon=True)
    t.start()


if __name__ == "__main__":
    r = run(force=True)
    print(json.dumps({
        "verification_date": r["verification_date"], "quote_date": r["quote_date"],
        "quote_count": r["quote_count"], "gaps": r["gaps"],
        "top5": {k: v.get("summary") for k, v in r["top5"].get("variants", {}).items()},
        "intraday": {k: v.get("summary") for k, v in r["intraday"].items()},
    }, ensure_ascii=False, indent=2))
