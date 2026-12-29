#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 data/concept_enrich.json 内嵌进 index.html 并接入展示兜底（幂等、增量）。

改动均为新增，不改原有 6 平台逻辑与评分/预测：
  1) 注入 const __CONCEPT_ENRICH = {...};（含 name2code 名称反查）
  2) 新增 __applyConceptEnrich()（只在评分完成后补展示字段，不触碰 calc）；
  3) buildUniverse 中 state.universe.forEach(scoreStock) 之后调用一次；
  4) note 末尾补一行数据来源说明；
  5) 新增 __conceptHTML()：按代码或名称生成「相关概念 + 关联热点概念」两行；
  6) Top5 行（t5RowHTML）与五股增强层 LLM 研判表（loadComp）接入该展示；
  7) 第 7 板块「AI连板选股」持仓卡片（draw/holds）与观察池表格接入同一展示。
"""
import json
import os
import re
import sys

BASE = os.path.dirname(os.path.abspath(__file__))
INDEX = os.path.join(BASE, "index.html")
DATA = os.path.join(BASE, "data", "concept_enrich.json")

FN = r'''/* 概念/热点全量覆盖（增量）：只补展示字段，不影响评分、概率与预测 */
function __applyConceptEnrich(){
  const E=(typeof __CONCEPT_ENRICH!=='undefined'&&__CONCEPT_ENRICH)||{};
  if(!E.concepts)return;
  state.universe.forEach(x=>{
    const extra=E.concepts[x.code6]||[];
    x.relConcepts=Array.from(new Set((x.relConcepts||[]).concat(extra))).slice(0,14);
    x.allConcepts=x.relConcepts;
    if(!x.relConcepts.length){const fb=[x.hybk,x.theme].filter(Boolean);x.relConcepts=fb.length?fb.slice(0,1):['综合'];x.allConcepts=x.relConcepts;}
    if(!x.hotConcepts||!x.hotConcepts.length)x.hotConcepts=(E.hot||{})[x.code6]||[];
    if(!x.hotConcepts||!x.hotConcepts.length)x.hotConcepts=[{name:x.relConcepts[0],chg:(E.chg||{})[x.relConcepts[0]]}];
  });
}
'''

CALL = '  try{__applyConceptEnrich()}catch(e){console.warn("[concept-enrich]",e)}\n'
NOTE = ('「相关概念」「关联热点概念」已对全部候选个股及 Top5 / 五股增强层等所有选股结果做全量覆盖：'
        '以通达信 GN 概念板块成分股与板块真实涨跌幅补齐，既有核实分类优先保留，不改动评分与预测口径。')

# 按代码或股票名称生成两行概念组（纯展示，不参与任何打分/预测）
FN2 = r'''/* 概念/热点展示组件（增量）：供 Top5 行、五股增强层等独立数据源复用 */
function __conceptHTML(nameOrCode){
  const E=(typeof __CONCEPT_ENRICH!=='undefined'&&__CONCEPT_ENRICH)||{};
  if(!E.concepts)return '';
  let code=String(nameOrCode==null?'':nameOrCode).trim();
  if(!/^\d{6}$/.test(code))code=(E.name2code||{})[code]||'';
  const cs=(E.concepts[code]||[]).slice(0,4);
  if(!cs.length)return '';
  let hs=(E.hot||{})[code]||[];
  if(!hs.length)hs=cs.slice(0,2).map(n=>({name:n,chg:(E.chg||{})[n]}));
  const escS=t=>String(t).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
  const tag=(n,isHot,chg)=>{
    let b='';
    if(isHot&&chg!=null&&isFinite(chg)){
      const v=Number(chg),col=v>=0?'#e2574c':'#2fc586';
      b='<b style="color:'+col+'">'+(v>=0?'+':'')+v.toFixed(2)+'%</b>';
    }
    return '<span class="concept-tag'+(isHot?' hot':'')+'"'+(isHot&&chg!=null?' title="所属概念板块当日涨幅 '+(chg>=0?'+':'')+Number(chg).toFixed(2)+'%"':'')+'>'+escS(n)+b+'</span>';
  };
  return '<div class="concept-groups ce-inline">'
    +'<div class="cg"><span class="cg-label">相关概念</span><div class="cg-tags">'+cs.map(n=>tag(n,false)).join('')+'</div></div>'
    +'<div class="cg hotgroup"><span class="cg-label">关联热点概念</span><div class="cg-tags">'
    +(hs.length?hs.slice(0,3).map(h=>tag(h.name,true,h.chg)).join(''):'<span class="rail-empty">暂无命中今日热点</span>')
    +'</div></div></div>';
}
/* 主脚本与五股增强层分属不同 IIFE，挂到 window 供其复用 */
if(typeof window!=='undefined'){window.__conceptHTML=__conceptHTML;}
'''

CSS = r'''/* 概念增强：Top5 行 / 五股增强层内嵌概念组（纯样式新增） */
.t5-cg{grid-column:1/-1;margin-top:1px}
.ce-inline .cg-label{width:56px;font-size:8px;padding-top:0}
.ce-inline .cg-tags{flex-wrap:wrap;gap:3px}
.ce-inline .concept-tag{font-size:8.5px;padding:1px 5px;border-radius:5px;line-height:1.35}
.ce-inline .concept-tag b{font-size:8px;margin-left:3px;font-weight:650}
.ce-inline .concept-groups{margin-top:0}
.eh-cgrow td{text-align:left!important;padding:2px 8px 7px!important;border-bottom:1px solid var(--eh-line)}
'''

CSS_ALPHA = r'''#pf-alpha .a-cg{margin-top:7px}
#pf-alpha .a-cg .concept-groups{display:flex;flex-direction:column;gap:3px}
#pf-alpha .a-cgrow td{padding:3px 12px 8px}
#pf-alpha .a-cgrow .concept-groups{display:flex;flex-direction:column;gap:3px}
'''

FN2_OLD_TAIL = "    +'</div></div></div>';\n}\n"

CSS_ANCHOR = '.t5-fbi.na b{color:#6b7a8f}\n'
T5_OLD = "      +t5FactorBars(p)\n      +'</div>';"
T5_NEW = "      +t5FactorBars(p)\n      +'<div class=\"t5-cg\">'+__conceptHTML(p.code)+'</div>'\n      +'</div>';"
COMP_OLD = "        return '<tr><td>'+(i+1)+'</td><td>'+esc(x.name)+'</td><td class=\"'+viewCls(x.view)+'\">'+esc(x.view)+'</td><td style=\"text-align:left\">'+esc(x.one_line||'')+'</td></tr>';"
COMP_NEW = ("        return '<tr><td>'+(i+1)+'</td><td>'+esc(x.name)+'</td><td class=\"'+viewCls(x.view)+'\">'+esc(x.view)+'</td><td style=\"text-align:left\">'+esc(x.one_line||'')+'</td></tr>'\n"
            "          +'<tr class=\"eh-cgrow\"><td colspan=\"4\">'+(window.__conceptHTML?window.__conceptHTML(x.name):'')+'</td></tr>';")

COMP_OLD_CALL = "'<tr class=\"eh-cgrow\"><td colspan=\"4\">'+__conceptHTML(x.name)+'</td></tr>'"
COMP_NEW_CALL = "'<tr class=\"eh-cgrow\"><td colspan=\"4\">'+(window.__conceptHTML?window.__conceptHTML(x.name):'')+'</td></tr>'"

ALPHA_HOLD_OLD = "        '<div class=\"fac\">'+ftext(s.factor_detail)+'</div>'+\n"
ALPHA_HOLD_NEW = ("        '<div class=\"fac\">'+ftext(s.factor_detail)+'</div>'+\n"
                  "        '<div class=\"a-cg\">'+(window.__conceptHTML?window.__conceptHTML(s.code):'')+'</div>'+\n")
ALPHA_WATCH_OLD = "+'</td></tr>'}).join('')+"
ALPHA_WATCH_NEW = ("+'</td></tr><tr class=\"a-cgrow\"><td colspan=\"7\">'"
                   "+(window.__conceptHTML?window.__conceptHTML(s.code):'')+'</td></tr>'}).join('')+")


def ensure_name2code(d):
    """用 easy-tdx 全 A 行情补一份 名称→6位代码 映射（一次调用，结果写回 json 复用）。"""
    if d.get("name2code"):
        return
    sys.path.insert(0, "/workspace/concept_sidecar/vendor")
    from easy_tdx import UnifiedTdxClient, Category
    with UnifiedTdxClient(timeout=15) as c:
        df = c.get_stock_quotes_list(Category.A, count=6000)
    d["name2code"] = {str(r["name"]).strip(): str(r["code"]).strip().zfill(6)
                      for _, r in df.iterrows()}
    json.dump(d, open(DATA, "w", encoding="utf-8"), ensure_ascii=False, separators=(",", ":"))
    print(f"name2code 已补 {len(d['name2code'])} 条")


def main():
    d = json.load(open(DATA, encoding="utf-8"))
    ensure_name2code(d)
    s = open(INDEX, encoding="utf-8").read()
    orig = s
    const = "const __CONCEPT_ENRICH=" + json.dumps(d, ensure_ascii=False, separators=(",", ":")) + ";\n"

    if "const __CONCEPT_ENRICH=" in s:
        s = re.sub(r"const __CONCEPT_ENRICH=.*?;\n", const, s, count=1, flags=re.S)
    else:
        assert "const CONCEPT_DB={" in s, "未找到 CONCEPT_DB 注入点"
        s = s.replace("const CONCEPT_DB={", const + "const CONCEPT_DB={", 1)

    if "function __applyConceptEnrich()" not in s:
        assert "function rebuildSections(){" in s, "未找到函数注入点"
        s = s.replace("function rebuildSections(){", FN + "function rebuildSections(){", 1)

    # 清理旧调用（含误注入位置），再精确插到 buildUniverse 的 scoreStock 之后
    s = s.replace(CALL, "")
    anchor = "state.universe.forEach(scoreStock);\n  applyEVPrior();"
    assert anchor in s, "未找到 buildUniverse 调用注入点"
    s = s.replace(anchor, "state.universe.forEach(scoreStock);\n" + CALL + "  applyEVPrior();", 1)

    if NOTE not in s:
        s = s.replace("创业板 300/301 已剔除。" + NOTE.replace('及 Top5 / 五股增强层等所有选股结果', ''),
                      "创业板 300/301 已剔除。" + NOTE, 1)
        if NOTE not in s:
            s = re.sub(r"(「相关概念」「关联热点概念」已对[^<]*?</aside>)", NOTE + "</aside>", s, count=1)

    # 5) 通用展示组件：幂等注入到 __applyConceptEnrich 之后（主脚本 IIFE 内）
    if "function __conceptHTML(" not in s:
        assert "function rebuildSections(){" in s
        s = s.replace("function rebuildSections(){", FN2 + "function rebuildSections(){", 1)
    elif "window.__conceptHTML=__conceptHTML" not in s:
        # 旧版组件未挂 window，补上供增强层 IIFE 复用
        assert FN2_OLD_TAIL in s
        s = s.replace(FN2_OLD_TAIL, FN2_OLD_TAIL +
                      "/* 主脚本与五股增强层分属不同 IIFE，挂到 window 供其复用 */\n"
                      "if(typeof window!=='undefined'){window.__conceptHTML=__conceptHTML;}\n", 1)
    if CSS_ANCHOR in s and ".t5-cg{grid-column:1/-1" not in s:
        s = s.replace(CSS_ANCHOR, CSS_ANCHOR + CSS, 1)
    if CSS_ANCHOR in s and "#pf-alpha .a-cg{margin-top" not in s:
        s = s.replace(CSS_ANCHOR, CSS_ANCHOR + CSS_ALPHA, 1)

    # 6) Top5 行 + 五股增强层 LLM 表接入（仅追加展示，不动数据与评分）
    if "+'<div class=\"t5-cg\">'" not in s:
        assert T5_OLD in s, "未找到 t5RowHTML 注入点"
        s = s.replace(T5_OLD, T5_NEW, 1)
    if "window.__conceptHTML(x.name)" not in s:
        if COMP_OLD_CALL in s:
            s = s.replace(COMP_OLD_CALL, COMP_NEW_CALL, 1)
        else:
            assert COMP_OLD in s, "未找到 loadComp 注入点"
            s = s.replace(COMP_OLD, COMP_NEW, 1)

    # 7) 第 7 板块：持仓卡片 + 观察池表格（独立 IIFE，统一走 window 组件）
    if "'<div class=\"a-cg\">'" not in s:
        assert ALPHA_HOLD_OLD in s, "未找到 alpha 持仓卡片注入点"
        s = s.replace(ALPHA_HOLD_OLD, ALPHA_HOLD_NEW, 1)
    if "class=\"a-cgrow\"" not in s:
        assert ALPHA_WATCH_OLD in s, "未找到 alpha 观察池注入点"
        s = s.replace(ALPHA_WATCH_OLD, ALPHA_WATCH_NEW, 1)

    open(INDEX, "w", encoding="utf-8").write(s)
    print(f"index.html: {len(orig)} -> {len(s)} 字节 (+{len(s)-len(orig)})")
    print(f"内嵌 {d['stock_count']} 只股票 / {d['concept_count']} 个概念，built_at={d['built_at']}")


if __name__ == "__main__":
    main()
