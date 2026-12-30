# -*- coding: utf-8 -*-
"""
参考组专用：全A（沪深主板 + 创业板，非 ST/退市）真实日K缓存与统一收盘因子计算。

边界：
  1) 只读腾讯公开行情（ifzq.gtimg.cn 日K、qt.gtimg.cn 批量报价、腾讯 mktHs/rank 股票列表），
     不写上游、不触发上游 /api/run，绝不改动主模型名单/权重/台账。
  2) 缓存落在 snapshot/cache/ref_kline_cache.json（在版本化只读镜像之外，不影响 49 份 manifest 哈希）。
  3) 因子定义与主模型 v2.0.0 对齐（实测收盘样本 mom5/mom20/amp/vola/pos20 精确一致）：
       mom5  = C / C[-6] - 1 (%)
       mom20 = C / C[-21] - 1 (%)
       amp   = (H - L) / C[-2] (%)（前复权）
       vola  = 近 20 日涨跌幅的总体标准差 pstdev（百分点）
       pos20 = (C - min(C[-20:])) / (max(C[-20:]) - min(C[-20:]))
       vr    = 当日成交量 / 前 5 日均量（日K量比；与盘中量比口径不同，统一标注为 close_vr）
     四因子分位与综合分：分位 = 降序中位秩 (N - rank0 - 0.5)/N，score = 0.4 + 0.22 * mean(fs4)。
"""
import bisect
import datetime as _dt
import json
import os
import statistics
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple

import requests

from engine import daily_cycle as dc
try:
    from engine import atomic_io as aio
except ImportError:  # 允许直接以脚本运行本模块
    import atomic_io as aio

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CACHE_DIR = os.path.join(BASE_DIR, "snapshot", "cache")
CACHE_FILE = os.path.join(CACHE_DIR, "ref_kline_cache.json")

KLINE_API = "https://ifzq.gtimg.cn/appstock/app/kline/kline"
RANK_API = "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/mktHs/rank"
UA = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}

_KEEP_BARS = 70
_MEM: Dict[str, Any] = {"mtime": None, "data": None, "sym_dates": {}, "score_cache": {}}
_LOCK = threading.Lock()
_REFRESHING = False


def _f(v: Any) -> float:
    try:
        x = float(v)
        return x if x == x else 0.0
    except Exception:
        return 0.0


def _board_of(sym: str) -> str:
    if sym.startswith("sh60") or sym.startswith("sz00"):
        return "主板"
    if sym.startswith("sz30"):
        return "创业板"
    return ""


def _fetch_rank_symbols() -> List[str]:
    r = requests.get(RANK_API, params={"l": 6000, "p": 1, "t": "ranka/chr", "o": 0},
                     headers=UA, timeout=15)
    r.raise_for_status()
    out: List[str] = []
    for x in r.json().get("data") or []:
        sym = str(x.get("code") or "")
        name = str(x.get("name") or "")
        if sym[:4] not in ("sh60", "sz00", "sz30"):
            continue
        if "ST" in name.upper() or "退" in name:
            continue
        out.append(sym)
    return sorted(set(out))


def _fetch_float_shares(syms: List[str]) -> Dict[str, float]:
    """由腾讯批量报价 成交量(手)/换手率 推算流通股本（股）。"""
    out: Dict[str, float] = {}
    batches = [syms[i:i + 60] for i in range(0, len(syms), 60)]

    def one(b):
        res = {}
        try:
            r = requests.get(dc.QUOTE_API + ",".join(b), headers=UA, timeout=8)
            for line in r.content.decode("gbk", "ignore").strip().split(";"):
                if "~" not in line:
                    continue
                key = line.split("=")[0].strip().replace("v_", "")
                f = line.split("~")
                if len(f) < 50:
                    continue
                vol_hand = _f(f[36])
                turn = _f(f[38])
                if vol_hand > 0 and turn > 0:
                    res[key] = vol_hand * 100.0 / (turn / 100.0)
        except Exception:
            pass
        return res

    with ThreadPoolExecutor(max_workers=16) as ex:
        for d in ex.map(one, batches):
            out.update(d)
    return out


def _fetch_one_kline(sym: str, count: int = _KEEP_BARS) -> List[List[Any]]:
    for attempt in (0, 1):
        try:
            r = requests.get(KLINE_API, params={"param": "%s,day,,%s,%d" % (sym, "", count)},
                             headers=UA, timeout=10)
            d = (r.json().get("data") or {}).get(sym) or {}
            arr = d.get("day") or d.get("qfqday") or []
            bars: List[List[Any]] = []
            for k in arr:
                if len(k) < 6:
                    continue
                bars.append([str(k[0]), round(_f(k[1]), 4), round(_f(k[2]), 4),
                             round(_f(k[3]), 4), round(_f(k[4]), 4), _f(k[5])])
            return bars[-count:]
        except Exception:
            time.sleep(0.3 * (attempt + 1))
    return []


def refresh_cache(workers: int = 64, symbols_limit: Optional[int] = None) -> Dict[str, Any]:
    """全市场日K拉取并原子写缓存（约 60~90 秒；供后台调度或离线任务调用）。"""
    global _REFRESHING
    with _LOCK:
        if _REFRESHING:
            return {"ok": False, "status": "already_running"}
        _REFRESHING = True
    t0 = time.time()
    try:
        syms = _fetch_rank_symbols()
        if symbols_limit:
            syms = syms[:symbols_limit]
        fsh = _fetch_float_shares(syms)
        with ThreadPoolExecutor(max_workers=workers) as ex:
            arrs = list(ex.map(_fetch_one_kline, syms))
        symbols: Dict[str, Any] = {}
        max_d = ""
        ok_n = 0
        for sym, bars in zip(syms, arrs):
            if not bars:
                continue
            ok_n += 1
            last_d = bars[-1][0]
            if last_d > max_d:
                max_d = last_d
            # 已非上市/长期停牌但历史有K的也保留，factors_at 会按基准日是否实际成交过滤
            symbols[sym] = {"b": bars, "fs": round(fsh.get(sym, 0.0), 0)}
        data = {
            "schema": "ref_kline/v1",
            "updated_at": _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).isoformat(timespec="seconds"),
            "last_date": max_d, "symbols_n": len(symbols),
            "elapsed_sec": round(time.time() - t0, 2),
            "source": "tencent kline (raw day OHLCV) + qt.gtimg.cn turnover",
            "symbols": symbols,
        }
        payload = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        os.makedirs(CACHE_DIR, exist_ok=True)
        # M-22：统一走 atomic_io（唯一临时名 + fsync + 长度校验 + 重试）
        aio.atomic_write(CACHE_FILE, payload)
        load_cache(force=True)
        return {"ok": True, "status": "refreshed", "symbols": len(symbols),
                "last_date": max_d, "elapsed_sec": data["elapsed_sec"]}
    finally:
        with _LOCK:
            _REFRESHING = False


def refresh_async_if_due(min_interval_sec: int = 900) -> bool:
    """后台非阻塞刷新：盘中缺当日 bar 时补齐一次，收盘后按间隔刷新定格。"""
    global _REFRESHING
    now = dc.bj_now()
    today = now.date().isoformat()
    hm = now.hour * 60 + now.minute
    if not dc.is_trading_day(today) or hm < 9 * 60 + 35:
        return False
    lg = load_cache()
    cache_last = str((lg or {}).get("last_date") or "")
    mtime = os.path.getmtime(CACHE_FILE) if os.path.isfile(CACHE_FILE) else 0
    age = time.time() - mtime
    if hm < 15 * 60 + 5:
        # 盘中：每 30 分钟刷新一次当日日K bar，四因子与模拟标签随最新行情同步；防重启连刷
        if age < max(min_interval_sec, 1800):
            return False
    else:
        if cache_last >= today and age < 20 * 3600:
            return False
        if age < min_interval_sec:
            return False
    with _LOCK:
        if _REFRESHING:
            return False
        _REFRESHING = True

    def run():
        global _REFRESHING
        try:
            # refresh_cache 内部会检查 _REFRESHING，这里直接调内部实现前先复位
            with _LOCK:
                _REFRESHING = False
            refresh_cache()
        except Exception:
            pass

    threading.Thread(target=run, daemon=True).start()
    return True


def load_cache(force: bool = False) -> Optional[Dict[str, Any]]:
    if not os.path.isfile(CACHE_FILE):
        return None
    mt = os.path.getmtime(CACHE_FILE)
    if not force and _MEM.get("data") is not None and _MEM.get("mtime") == mt:
        return _MEM["data"]
    try:
        d = json.loads(open(CACHE_FILE, encoding="utf-8").read())
    except Exception:
        return None
    _MEM["data"] = d
    _MEM["mtime"] = mt
    _MEM["sym_dates"] = {}
    _MEM["score_cache"] = {}
    return d


def _dates_of(sym: str, bars: List[Any]) -> List[str]:
    ds = _MEM["sym_dates"].get(sym)
    if ds is None or len(ds) != len(bars):
        ds = [b[0] for b in bars]
        _MEM["sym_dates"][sym] = ds
    return ds


def factors_at(sym: str, entry: Dict[str, Any], bd: str) -> Optional[Dict[str, Any]]:
    """计算基准日 bd 收盘时点的全部数值基因；当日无成交或历史不足 25 日返回 None。"""
    bars = entry.get("b") or []
    if len(bars) < 26:
        return None
    dates = _dates_of(sym, bars)
    idx = bisect.bisect_left(dates, bd)
    if idx >= len(bars) or dates[idx] != bd or idx < 25:
        return None
    sl = bars[:idx + 1]
    c = [b[2] for b in sl]
    h = [b[3] for b in sl]
    l = [b[4] for b in sl]
    v = [b[5] for b in sl]
    o = sl[-1][1]
    if c[-1] <= 0 or c[-2] <= 0 or c[-6] <= 0 or c[-21] <= 0 or c[-4] <= 0:
        return None
    v5_prev = sum(v[-6:-1]) / 5.0
    v5 = sum(v[-5:]) / 5.0
    v20 = sum(v[-20:]) / 20.0
    if v5_prev <= 0 or v20 <= 0 or sl[-1][5] <= 0:
        return None
    rets20 = [(c[i] / c[i - 1] - 1.0) * 100.0 for i in range(len(c) - 20, len(c))]
    c20 = c[-20:]
    cmin, cmax = min(c20), max(c20)
    amp_t = (h[-1] - l[-1]) / c[-2] * 100.0
    amp5 = sum((h[i] - l[i]) / c[i - 1] * 100.0 for i in range(len(h) - 5, len(h)) if c[i - 1] > 0) / 5.0
    fs = float(entry.get("fs") or 0.0)
    turn = (sl[-1][5] * 100.0 / fs * 100.0) if fs > 0 else None
    nmc_yi = (c[-1] * fs / 1e8) if fs > 0 else None
    return {
        "mom5": round((c[-1] / c[-6] - 1.0) * 100.0, 3),
        "mom20": round((c[-1] / c[-21] - 1.0) * 100.0, 3),
        "vr": round(sl[-1][5] / v5_prev, 3),
        "amp": round(amp_t, 3),
        "vola": round(statistics.pstdev(rets20), 3),
        "pos20": round((c[-1] - cmin) / (cmax - cmin), 3) if cmax > cmin else 0.5,
        "base_pct": round((c[-1] / c[-2] - 1.0) * 100.0, 3),
        "turnover": round(turn, 2) if turn is not None else None,
        "nmc": round(nmc_yi, 2) if nmc_yi is not None else None,
        "clv": round((c[-1] - l[-1]) / (h[-1] - l[-1]), 3) if h[-1] > l[-1] else 0.5,
        "ret3": round((c[-1] / c[-4] - 1.0) * 100.0, 3),
        "vol_trend": round(v5 / v20, 3),
        "amp5": round(amp5, 3),
        "gap_open": round((o / c[-2] - 1.0) * 100.0, 3),
        "close": c[-1], "open": o,
    }


def universe_scores(bd: str) -> Dict[str, Dict[str, Any]]:
    """全合格池在 bd 收盘的四因子分位与综合分（按 cache mtime + bd 记忆化）。"""
    cache = load_cache()
    if not cache:
        return {}
    key = (cache.get("updated_at"), bd)
    ck = key[0] + "|" + key[1]
    if ck in _MEM["score_cache"]:
        return _MEM["score_cache"][ck]
    syms = cache.get("symbols") or {}
    feats: Dict[str, Dict[str, Any]] = {}
    for sym, ent in syms.items():
        f = factors_at(sym, ent, bd)
        if f is not None:
            feats[sym] = f
    n = len(feats)
    fs_maps: Dict[str, Dict[str, float]] = {}
    for k in ("mom5", "mom20", "vr", "amp"):
        ordered = sorted(feats.items(), key=lambda kv: (-kv[1][k], kv[0]))
        m: Dict[str, float] = {}
        for rk, (sym, _) in enumerate(ordered):
            m[sym] = (n - rk - 0.5) / n if n else 0.5
        fs_maps[k] = m
    out: Dict[str, Dict[str, Any]] = {}
    for sym, f in feats.items():
        fsc = {k: round(fs_maps[k][sym], 4) for k in ("mom5", "mom20", "vr", "amp")}
        raw = sum(fsc.values()) / 4.0
        f["factor_scores"] = fsc
        f["score_raw"] = round(raw, 4)
        f["score"] = round(0.4 + 0.22 * raw, 4)
        out[sym] = f
    _MEM["score_cache"][ck] = out
    if len(_MEM["score_cache"]) > 30:
        for oldk in list(_MEM["score_cache"].keys())[:-20]:
            _MEM["score_cache"].pop(oldk, None)
    return out


def outcome_at(sym: str, target_date: str) -> Optional[Dict[str, Any]]:
    """按主口径 next_open_to_close_up 用真实日K OHLC 核算指定目标日；一字板按剔一字板口径剔除。"""
    cache = load_cache()
    ent = ((cache or {}).get("symbols") or {}).get(sym)
    if not ent:
        return None
    bars = ent.get("b") or []
    dates = _dates_of(sym, bars)
    idx = bisect.bisect_left(dates, target_date)
    if idx >= len(bars) or dates[idx] != target_date or idx < 1:
        return None
    o, c, h, l = bars[idx][1], bars[idx][2], bars[idx][3], bars[idx][4]
    pc = bars[idx - 1][2]
    if o <= 0 or pc <= 0:
        return None
    flat = abs(o - h) < 1e-6 and abs(l - h) < 1e-6
    yz = bool(flat and (o / pc - 1.0) * 100.0 >= 9.5)
    row = {
        "open": o, "entry_open": o, "close": c, "target_close": c, "base_close": pc,
        "high": h, "low": l, "quote_time": target_date.replace("-", "") + "150000",
        "excluded_yiziban": yz,
    }
    if yz:
        row.update({"ret_la": None, "up_la": False, "hit": None, "status": "excluded_yiziban"})
    else:
        r = round((c / o - 1.0) * 100.0, 4)
        row.update({"ret_la": r, "up_la": r > 0, "hit": r > 0, "status": "ok"})
    return row


if __name__ == "__main__":
    print(refresh_cache())
