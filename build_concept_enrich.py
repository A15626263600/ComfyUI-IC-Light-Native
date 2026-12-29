#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
生成「相关概念 / 关联热点概念」增强数据（供 index.html 内嵌）。

数据源（均为真实行情/分类，不伪造）：
  1) easy-tdx BoardType.GN 概念板块列表 269 个：price / pre_close 计算当日真实涨幅；
  2) 每个概念的成分股 get_board_members：构建 股票→概念 反向映射；
  3) concept_sidecar/baseline/static_concepts.json：已核实的同花顺概念分类（106 股）；
  4) index.html 内 THS_CONCEPTS / CONCEPT_DB：前端既有核实分类（作为补充）。

产物 data/concept_enrich.json：
  { "built_at", "concept_count", "stock_count", "chg": {概念名: 涨幅},
    "concepts": {code6: [概念名(按涨幅降序,最多8)]},
    "hot": {code6: [{name, chg}(最多3)]} }

用法：python3 build_concept_enrich.py [--sleep 0.02] [--timeout 10]
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import re
import sys
import time
from collections import defaultdict

BASE = os.path.dirname(os.path.abspath(__file__))
VENDOR = "/workspace/concept_sidecar/vendor"
sys.path.insert(0, VENDOR)

OUT = os.path.join(BASE, "data", "concept_enrich.json")
BASELINE = "/workspace/concept_sidecar/baseline/static_concepts.json"
INDEX = os.path.join(BASE, "index.html")


def load_board_data(sleep: float, timeout: float):
    from easy_tdx import UnifiedTdxClient, BoardType

    with UnifiedTdxClient(timeout=timeout) as c:
        df = c.get_board_list(BoardType.GN, count=10000)
    chg = {}
    boards = []
    for _, r in df.iterrows():
        name = str(r["name"]).strip()
        code = str(r["code"]).strip()
        try:
            pct = round((float(r["price"]) / float(r["pre_close"]) - 1) * 100, 2)
        except Exception:
            pct = 0.0
        chg[name] = pct
        boards.append((code, name))
    print(f"[板块] {len(boards)} 个 GN 概念，涨幅范围 {min(chg.values())}% ~ {max(chg.values())}%")

    stock = defaultdict(set)  # code6 -> set(概念名)
    ok = fail = 0
    for i, (code, name) in enumerate(boards, 1):
        try:
            with UnifiedTdxClient(timeout=timeout) as c:
                m = c.get_board_members(code, count=100000)
            for _, r in m.iterrows():
                c6 = str(r["code"]).strip().zfill(6)
                stock[c6].add(name)
            ok += 1
        except Exception as e:
            fail += 1
            if fail <= 3:
                print(f"[WARN] 成分股失败 {name}: {e}")
        if i % 50 == 0:
            print(f"  进度 {i}/{len(boards)} 已覆盖 {len(stock)} 只", flush=True)
        if sleep:
            time.sleep(sleep)
    print(f"[成分股] 成功 {ok} 失败 {fail}，覆盖 {len(stock)} 只股票")
    return chg, stock


def load_baseline() -> dict:
    """baseline/static_concepts.json 结构兼容：{code6: [概念]} 或反转字典。"""
    out = defaultdict(set)
    try:
        d = json.load(open(BASELINE, encoding="utf-8"))
        if isinstance(d, dict):
            for _, v in d.items():
                if isinstance(v, list) and v and isinstance(v[0], str) and not re.fullmatch(r"\d{6}", str(v[0])):
                    # 形态 {概念名: [code6...]}
                    continue
                if isinstance(v, dict):
                    for kk, vv in v.items():
                        if not isinstance(vv, list):
                            continue
                        if re.fullmatch(r"\d{6}", str(kk)):
                            out[str(kk)].update(str(x) for x in vv if x)
                        else:
                            for c in vv:
                                out[str(c).zfill(6)].add(str(kk))
                elif isinstance(v, list) and re.fullmatch(r"\d{6}", str(_)):
                    out[str(_)].update(str(x) for x in v if x)
    except Exception as e:
        print(f"[WARN] baseline 读取失败: {e}")
    return out


def load_index_maps() -> dict:
    """解析前端既有 THS_CONCEPTS（JSON 风格）与 CONCEPT_DB（Python 字面量风格）。"""
    out = defaultdict(set)
    try:
        s = open(INDEX, encoding="utf-8").read()
        # 逐条抓 "code":[...] / 'code':[...]，兼容 THS_CONCEPTS、CONCEPT_DB 与尾部的历史固化段
        for m in re.finditer(r"[\"'](\d{6})[\"']\s*:\s*(\[[^\]]*\])", s):
            try:
                names = ast.literal_eval(m.group(2))
                out[m.group(1)].update(str(x) for x in names if x)
            except Exception:
                pass
    except Exception as e:
        print(f"[WARN] index 概念映射读取失败: {e}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sleep", type=float, default=0.02)
    ap.add_argument("--timeout", type=float, default=10.0)
    args = ap.parse_args()

    chg, stock = load_board_data(args.sleep, args.timeout)
    for src in (load_baseline(), load_index_maps()):
        for c, names in src.items():
            stock[c].update(names)
            for n in names:
                chg.setdefault(n, None)  # 静态分类无板块涨幅，热度排序时置后

    concepts, hot = {}, {}
    for c, names in stock.items():
        ranked = sorted(names, key=lambda n: (chg.get(n) is None, -(chg.get(n) or -999)))
        concepts[c] = ranked[:6]
        hot[c] = [{"name": n, "chg": chg[n]} for n in ranked[:2] if chg.get(n) is not None]
        if not hot[c] and concepts[c]:
            hot[c] = [{"name": concepts[c][0]}]

    out = {
        "built_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "concept_count": len(chg),
        "stock_count": len(concepts),
        "source": "easy-tdx GN 板块(真实涨幅) + 成分股 + 同花顺已核实概念分类",
        "chg": {k: v for k, v in chg.items() if v is not None},
        "concepts": concepts,
        "hot": hot,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    print(f"[输出] {OUT}  {os.path.getsize(OUT)} 字节，{len(concepts)} 只股票，"
          f"有热点 {sum(1 for v in hot.values() if v)} 只")


if __name__ == "__main__":
    main()
