/* ===== 打开即核验 · 数据时间契约状态条（2026-12-23）=====
   依赖：首页注入的 window.__DATA_CONTRACT__（服务端 market_phase + 云端 session/date-gate）。
   职责：把「数据日期 / 定格时刻 / 交易时段 / 核验结论 / 下次更新」显示给人看，
        休盘时明确「数据定格于最后交易时刻 15:00」，绝不把旧数据当实时。
   只读展示，不改动平台任何选股、排序、模型与参数。 */
(function () {
  'use strict';
  var C = window.__DATA_CONTRACT__ || {};
  var P = C.phase || {};
  var A = C.audit || {};
  var frozen = (typeof C.frozen === 'boolean') ? C.frozen : !!P.frozen;
  window.__MARKET_FROZEN__ = frozen;
  window.__DATA_DATE__ = C.data_date || P.data_date || '';
  window.__FREEZE_AT__ = C.freeze_at || P.freeze_at || '';

  var date = window.__DATA_DATE__;
  var label = C.phase_label || P.label || '未知时段';
  var clock = C.clock || P.clock || '15:00';
  var freeze = String(window.__FREEZE_AT__).replace('T', ' ').replace('+08:00', '');
  var next = C.next_update || P.next_update || '';
  var verdict = C.verdict || '核验暂不可用';
  var total = A.total || 0, ok = A.ok || 0, stale = (A.stale || 0) + (A.mismatch || 0), warn = A.warn || 0;
  // v39 本地镜像模式：上游已彻底断开，顶部状态条统一为「本地镜像 · 本地引擎」口径
  var LM = (C.upstream_removed === true) || (C.source === 'local_mirror');
  var MC = C.mirror_check || {};
  var src = LM ? ('本地全量镜像（' + (MC.total || 0) + ' 份 SHA-256 逐文件校验 · 上游已彻底断开 · 本地引擎研判）') :
            (C.source === 'cloud' ? (frozen ? '云端统一·静止时段定格' : '云端统一·实时') :
            (C.source === 'cloud_frozen_snapshot' ? '云端统一·同步定格' :
            (C.source === 'zzshare_fallback' ? 'zzshare 当日保真源（数据网关限频降级）' : '定格快照兜底')));
  var bad = LM ? (MC.ok === false) : ((C.ok_data === false) || /存在不符合|不可用/.test(verdict));
  var cloudHint = LM
    ? '<span class="dcb-local" title="上游已彻底断开；全部数据由本地镜像与本地引擎提供，无令牌过期或上游不可用问题">本地引擎</span>'
    : ((C.source === 'zzshare_fallback')
      ? '<span class="dcb-cloud" title="数据网关限频，已切 zzshare 当日真实数据保真映射；云端恢复后自动切回">限频·保真</span>'
      : ((C.cloud_reachable === false) ? '<span class="dcb-cloud" title="直连上游不可达，使用云端同步定格数据">离线定格</span>' : ''));
  var ZR = C.zzshare_runtime || {};
  var zzHint = '';
  if (ZR.auto_install && !ZR.installed) {
    if (ZR.status === 'installing') {
      zzHint = '<span class="dcb-cloud" title="zzshare SDK 缺失，后台正在自动安装（失败也不影响平台使用）">zzshare 自动安装中</span>';
    } else {
      zzHint = '<span class="dcb-cloud" title="' + escAttr('zzshare SDK 未安装，自动安装暂未成功（失败也不影响平台使用）：' + String(ZR.error || '待安装')) + '">zzshare 未装·平台照常</span>';
    }
  }
  var R = C.replica || {}, V = C.versioning || {};
  var rstat = R.status || 'unverified';
  var rtxt = LM
    ? ('本地镜像 ' + (MC.checked || 0) + '/' + (MC.total || 0) + ' 份 SHA-256 逐文件校验通过 · 上游已断开')
    : (rstat === 'ok' ? '云端/本地哈希一致' :
       (rstat === 'local_dual_verified' ? '双副本一致（' + ((R.dual_backup && R.dual_backup.checked) || 0) + ' 份·逐文件哈希）·云端待比对' :
       (rstat === 'local_verified_only' ? '本地镜像已自校验·云端待比对' :
       (rstat === 'mismatch' ? '副本不一致·以云端为准' : '未核验'))));
  var rcls = LM ? ((MC.ok === false) ? 'dcb-bad' : 'dcb-good')
               : ((rstat === 'ok' || rstat === 'local_dual_verified' || rstat === 'local_verified_only') ? 'dcb-good' : 'dcb-bad');
  // 参考组（影子层）派生数据：平台双副本 × 云盘导出 三份 sha256
  var RB = C.ref_backup || {};
  if (RB.status === 'ok') rtxt += ' · 参考组三份一致';
  else if (RB.status) rtxt += ' · 参考组备份待核验';
  var AUX = C.auxiliary_archive || {};
  var auxOld = AUX.old_archives || [], auxMiss = AUX.missing_upstream || [];
  var vdays = (R.retention && R.retention.versions_available) || 0;
  var vkeep = (R.retention && R.retention.retention_trading_days) || 3;

  // 每日选出 → 隔天核验（真实 open/close 按主口径核算 + 上游时点缺口告警）
  var D = window.__DAILY_VERIFICATION__ || {};
  var V5 = (D.top5 && D.top5.variants) || {};
  var gaps = D.gaps || [];
  function fmtSum(s, brief) {
    if (!s || !s.n) return '—';
    var r = (s.avg_return_la === null || s.avg_return_la === undefined) ? 0 : s.avg_return_la;
    return s.hit + '/' + s.n + (brief ? ' ' : ' 命中 ') + (r >= 0 ? '+' : '') + r.toFixed(2) + '%';
  }
  // 参考组（影子层）：与主组同一核验日的盘后日志（window.__REF_GROUP__，engine/ref_group.py）
  var RG = window.__REF_GROUP__ || {};
  var rgeDue = (RG.entries || []).filter(function (e) {
    return D.verification_date && String(e.target_date || '') <= String(D.verification_date);
  });
  var rgeLast = rgeDue.length ? rgeDue[rgeDue.length - 1] : null;
  function refSum(k, brief) {
    var o = (rgeLast && rgeLast.outcome) ? (rgeLast.outcome[k] || {}) : {};
    return fmtSum(o.summary, brief);
  }
  var refText = rgeLast ? (' · 参考组（影子层）' + refSum('allA', false)) : '';
  var dvText = D.verification_date
    ? (D.verification_date + ' 选出→核验：全A ' + fmtSum(V5.allA && V5.allA.summary, false) +
       ' · 主板 ' + fmtSum(V5.main_board && V5.main_board.summary, false) + refText)
    : '待生成';
  var gapText = gaps.length
    ? (' · 缺口：' + gaps.map(function (g) {
        return String(g.label || g.key).replace(' AI 选股', '').replace('（收盘定格）', '') + (LM ? '本地镜像未含' : '上游未产出');
      }).join('、'))
    : '';

  // ---- 精简短文案（完整说明放进 title 悬浮与「明细」面板）----
  function escAttr(x) {
    return String(x == null ? '' : x).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }
  function mmdd(dstr) { return String(dstr || '').slice(5, 10) || String(dstr || ''); }
  var freezeClock = (freeze && freeze.length >= 16) ? freeze.slice(11, 16) : (clock || '15:00');
  var freezeShort = frozen ? freezeClock : ('实时 ' + (clock || ''));
  var freezeFull = frozen ? (date + ' ' + freezeClock + '（最后交易时刻）') : ('实时读取中 ' + clock);
  // 数据侧与时段侧拆开标注：数据日期 + 定格时刻 / 当前时段，避免「12-23 盘前 15:00」被误读成同一天
  var dataHead = frozen ? (mmdd(date) + ' 定格 ' + freezeShort) : (mmdd(date) + ' 实时 ' + (clock || ''));
  var curPhase = label + ((P.id === 'auction' || P.id === 'preopen' || P.id === 'close_auction') ? (' ' + (clock || '')) : '');
  var srcShort = LM ? (frozen ? '本地镜像·定格' : '本地镜像·实时') :
    (C.source === 'cloud' ? (frozen ? '云端定格' : '云端实时') :
    (C.source === 'cloud_frozen_snapshot' ? '云端定格' :
    (C.source === 'zzshare_fallback' ? 'zzshare保真源' : '本地快照')));
  var bakOk = LM ? (MC.ok !== false) : ((rcls === 'dcb-good') && (!RB.status || RB.status === 'ok'));
  var bakShort = LM ? ((MC.ok === false) ? '镜像异常' : ('本地✓ ' + (MC.checked || 0) + '/' + (MC.total || 0)))
                 : ((rstat === 'mismatch') ? '备份异常' : (bakOk ? '备份✓' : '备份待比'));
  var bakTitle = LM ? (rtxt + ' · 源 ' + (MC.manifest || 'snapshot/mirror/MANIFEST.json'))
                 : (rtxt + ' · 保留 ' + vdays + '/' + vkeep + ' 交易日版本');
  var auditShort = LM ? ('核验 ' + (MC.checked || 0) + '/' + (MC.total || 0) + (bad ? '✗' : '✓'))
                   : (total ? ('核验 ' + ok + '/' + total + (bad ? '✗' : '✓')) : verdict);
  var auditCls = bad ? 'dcb-bad' : ((LM ? 0 : (warn || stale)) ? 'dcb-warn' : 'dcb-good');
  var dvShort = D.verification_date
    ? ('全A ' + fmtSum(V5.allA && V5.allA.summary, true) +
       ' · 主板 ' + fmtSum(V5.main_board && V5.main_board.summary, true) +
       (rgeLast ? ' · 参考 ' + refSum('allA', true) : ''))
    : '待生成';
  var dvTitle = dvText + gapText + '（口径：次日开盘买→次日收盘，剔一字板）';
  var gapShort = gaps.length
    ? ('<span class="dcb-warn" title="' + escAttr(gapText.slice(3)) + '">缺 ' +
       gaps.map(function (g) { return String(g.label || g.key).slice(0, 5); }).join('/') + '</span>')
    : '';
  var nextShort = String(next || '').replace(/^\d{4}-/, '').replace(/（.*?）/g, '').replace(' 开盘', '');

  // 时段 × 数据源编排：当前时段口径 + 昨日数据拦截（session_plan / prev_day_guard）
  var SP = C.session_plan || {};
  var PG = C.prev_day_guard || {};
  var spBlocked = Number(PG.count || 0);
  var spLabel = SP.phase_label || label;
  var spShort = spLabel + (String(SP.expect || '') === 'prev_close' && !SP.live
      ? ' · 昨收 ' + mmdd(date) + '（非今日）' : (SP.live ? ' · 今日实时' : ' · 今日 ' + mmdd(date)));
  if (spBlocked) spShort += ' · 拦截 ' + spBlocked + ' 项旧日期';
  var spTitle = (SP.note || '') + (SP.guard ? ' · ' + SP.guard : '') +
    (spBlocked && PG.items && PG.items.length
      ? ' · 已拦截旧日期：' + PG.items.map(function (x) {
          return x.label + '(' + (x.observed || '—') + '→' + (x.expected || '—') + ')';
        }).join('、')
      : '');

  var box = document.createElement('div');
  box.id = 'dataContractBar';
  box.setAttribute('data-data-date', date);
  box.setAttribute('data-phase', P.id || '');
  box.innerHTML =
    '<div class="dcb-main">' +
      '<span class="dcb-item" title="数据日期 ' + escAttr(date) + ' · 数据定格 ' + escAttr(freezeFull) + ' · 当前时段 ' + escAttr(curPhase) + '">' +
        '<b class="dcb-date">' + escAttr(dataHead) + '</b> <b>当前 ' + escAttr(curPhase) + '</b></span>' +
      '<span class="dcb-item" title="数据来源：' + escAttr(src) + ' · ' + escAttr(freezeFull) + '"><span class="dcb-tag">源</span><b>' + escAttr(srcShort) + '</b></span>' +
      '<span class="dcb-item dcb-plan" title="' + escAttr(spTitle) + '"><span class="dcb-tag">时段</span><b class="' + (spBlocked ? (LM ? 'dcb-warn' : 'dcb-bad') : 'dcb-good') + '">' + escAttr(spShort) + '</b></span>' +
      '<span class="dcb-item" title="' + escAttr(bakTitle) + '"><b class="' + (bakOk ? 'dcb-good' : (rstat === 'mismatch' ? 'dcb-bad' : 'dcb-warn')) + '">' + bakShort + '</b></span>' +
      '<span class="dcb-item" title="' + escAttr(LM ? (verdict + '（逐块日期闸门明细：' + ok + '/' + total + ' 项符合，' + spBlocked + ' 项旧日期已拦截；历史归档已如实隔离）')
        : (verdict + '（' + ok + '/' + total + ' 项符合' + (stale ? '，' + stale + ' 项异常' : '') + (warn ? '，' + warn + ' 项待云端比对' : '') + '）')) + '"><b class="' + auditCls + '">' + escAttr(auditShort) + '</b></span>' +
      '<span class="dcb-item dcb-dv" title="' + escAttr(dvTitle) + '"><span class="dcb-tag">昨选今核</span><b class="' + (gaps.length ? 'dcb-warn' : 'dcb-good') + '">' + dvShort + '</b>' + (gapShort ? ' <span class="dcb-sep">·</span> ' + gapShort : '') + '</span>' +
      (nextShort ? '<span class="dcb-item dcb-next" title="下次更新：' + escAttr(next) + '">下次 ' + escAttr(nextShort) + '</span>' : '') +
      cloudHint + zzHint +
      '<button type="button" id="dcbFull" class="dcb-btn" title="全屏显示（隐藏浏览器栏）；iPhone 可点分享→添加到主屏幕后全屏打开">⛶ 全屏</button>' +
      (A.items && A.items.length ? '<button type="button" id="dcbToggle" class="dcb-btn">明细</button>' : '') +
    '</div>' +
    '<div class="dcb-mkt" id="dcbMkt" style="display:none"></div>' +
    '<div id="dcbDetail" class="dcb-detail" style="display:none"></div>';

  var css = document.createElement('style');
  css.textContent =
    '#dataContractBar{position:-webkit-sticky;position:sticky;top:0;z-index:99999;font:10px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;' +
    'background:rgba(20,26,38,.95);color:#dbe4f0;border-bottom:1px solid rgba(255,255,255,.12);padding:calc(4px + env(safe-area-inset-top,0px)) 26px 4px;letter-spacing:0;' +
    'margin:-24px -26px 6px}' +
    '#dataContractBar .dcb-main{display:flex;flex-wrap:wrap;align-items:center;gap:3px 8px}' +
    '#dataContractBar .dcb-item{display:inline-flex;align-items:center;gap:3px;white-space:nowrap}' +
    '#dataContractBar .dcb-dv{white-space:normal}' +
    '#dataContractBar .dcb-tag{color:#7f92ab;font-size:9px}#dataContractBar b{font-weight:600;color:#e8eef7}' +
    '#dataContractBar .dcb-date{color:#ffd166;font-size:10.5px}' +
    '#dataContractBar .dcb-sep{color:#4a5a72;margin:0 1px}' +
    '#dataContractBar .dcb-good{color:#5fd39a}#dataContractBar .dcb-bad{color:#ff8f8f}' +
    '#dataContractBar .dcb-warn{color:#ffb86b}' +
    '#dataContractBar .dcb-next{color:#8fa3bd;font-size:9px}' +
    '#dataContractBar .dcb-cloud{color:#ffd166;font-size:9px}' +
    '#dataContractBar .dcb-local{color:#5fd39a;font-size:9px;font-weight:600}' +
    '#dataContractBar .dcb-btn+.dcb-btn{margin-left:0}' +
    '#dataContractBar .dcb-btn{margin-left:auto;background:rgba(255,255,255,.08);color:#d6e0ee;border:1px solid rgba(255,255,255,.18);' +
      'border-radius:4px;padding:1px 7px;cursor:pointer;font-size:9.5px;line-height:1.5}' +
    '#dataContractBar .dcb-mkt{display:flex;flex-wrap:wrap;align-items:center;gap:3px 8px;margin-top:3px;padding-top:3px;' +
      'border-top:1px solid rgba(255,255,255,.07);font-size:9px;line-height:1.4}' +
    '#dataContractBar .mkt-lb{color:#7f92ab;font-size:8.5px;display:inline-flex;align-items:center;gap:3px;white-space:nowrap}' +
    '#dataContractBar .mkt-chip{display:inline-flex;align-items:center;gap:2px;padding:0 5px;border-radius:4px;' +
      'font-weight:700;white-space:nowrap;font-variant-numeric:tabular-nums;cursor:default}' +
    '#dataContractBar .mkt-chip i{font-style:normal;font-weight:500;font-size:8.5px;opacity:.92}' +
    '#dataContractBar .mkt-chip.m-up{color:#ff6b6b;background:rgba(255,99,99,.12);border:1px solid rgba(255,99,99,.26)}' +
    '#dataContractBar .mkt-chip.m-down{color:#3ddc97;background:rgba(61,220,151,.11);border:1px solid rgba(61,220,151,.25)}' +
    '#dataContractBar .mkt-chip.m-flat{color:#a9b8cc;background:rgba(169,184,204,.08);border:1px solid rgba(169,184,204,.2)}' +
    '#dataContractBar .mkt-rk{display:inline-flex;align-items:center;justify-content:center;width:11px;height:11px;' +
      'border-radius:50%;font-size:8px;font-weight:800;background:rgba(255,255,255,.14);color:#e8eef7;margin-right:1px}' +
    '#dataContractBar .mkt-chip.rk1 .mkt-rk{background:rgba(255,209,102,.26);color:#ffd166}' +
    '#dataContractBar .mkt-dot{width:5px;height:5px;border-radius:50%;display:inline-block}' +
    '#dataContractBar .mkt-dot.live{background:#ff5252;box-shadow:0 0 0 2px rgba(255,82,82,.22)}' +
    '#dataContractBar .mkt-dot.frozen{background:#7f92ab}' +
    '#dataContractBar .mkt-time{color:#6f8199;font-size:8px;white-space:nowrap}' +
    '#dataContractBar .mkt-tab{font-size:8px;color:#8fa3bd;border:1px solid rgba(255,255,255,.14);border-radius:3px;' +
      'padding:0 4px;cursor:pointer;background:transparent;line-height:1.5}' +
    '#dataContractBar .mkt-tab.on{color:#ffd166;border-color:rgba(255,209,102,.45);background:rgba(255,209,102,.08)}' +
    '#dataContractBar .mkt-swap{font-size:10.5px;font-weight:800;color:#1a1204;letter-spacing:.2px;' +
      'border:1px solid rgba(255,214,120,.95);border-radius:999px;padding:2px 12px;cursor:pointer;' +
      'background:linear-gradient(135deg,#ffd166,#ffb347);line-height:1.45;white-space:nowrap;' +
      'box-shadow:0 0 0 2px rgba(255,209,102,.16),0 2px 9px rgba(255,170,50,.32);' +
      'animation:dcbSwapPulse 2.2s ease-in-out infinite}' +
    '@keyframes dcbSwapPulse{0%,100%{box-shadow:0 0 0 2px rgba(255,209,102,.16),0 2px 9px rgba(255,170,50,.32)}' +
      '50%{box-shadow:0 0 0 5px rgba(255,209,102,.07),0 3px 13px rgba(255,170,50,.5)}}' +
    '#dataContractBar .mkt-swap:active{transform:translateY(1px)}' +
    '#dataContractBar .mkt-swap.on{color:#0b1420;background:linear-gradient(135deg,#a8dcff,#7fb2ff);' +
      'border-color:rgba(150,200,255,.95);animation:none;box-shadow:0 0 0 2px rgba(130,180,255,.18),0 2px 9px rgba(80,130,255,.3)}' +
    '#dataContractBar .dcb-hg-btn{display:inline-flex;align-items:center;gap:4px;height:18px;padding:0 8px;border-radius:6px;' +
      'border:1px solid rgba(242,182,92,.5);background:linear-gradient(135deg,rgba(242,182,92,.18),rgba(167,139,250,.16));' +
      'color:#ffd58a;font-size:9.5px;font-weight:700;cursor:pointer;white-space:nowrap;line-height:1;font-family:inherit}' +
    '#dataContractBar .dcb-hg-btn:before{content:"✦";color:#ffe2a8;font-size:10px}' +
    '#dataContractBar .dcb-hg-btn.af{border-color:rgba(167,139,250,.58);background:rgba(167,139,250,.13);color:#d8c4ff}' +
    '#dataContractBar .dcb-hg-btn.af:before{color:#d8c4ff}' +
    '#dataContractBar .dcb-hg-btn:hover{filter:brightness(1.25)}' +
    '#dataContractBar .dcb-cmp{flex-basis:100%;max-height:46vh;overflow:auto;margin-top:4px;padding:5px 7px;' +
      'border:1px solid rgba(120,160,255,.22);border-radius:5px;background:rgba(10,16,28,.72);font-size:9.5px;line-height:1.5}' +
    '#dataContractBar .dcb-cmp-head{display:flex;justify-content:space-between;gap:8px;color:#cfe0ff;font-weight:700;' +
      'border-bottom:1px solid rgba(255,255,255,.1);padding-bottom:3px;margin-bottom:3px}' +
    '#dataContractBar .dcb-cmp-date{color:#8fa3bd;font-weight:400}' +
    '#dataContractBar .dcb-cmp-th,#dataContractBar .dcb-cmp-row{display:grid;grid-template-columns:1fr 1fr;gap:6px;' +
      'padding:2px 0;border-bottom:1px solid rgba(255,255,255,.05)}' +
    '#dataContractBar .dcb-cmp-th{color:#7f92ab;font-size:8.5px}' +
    '#dataContractBar .dcb-cmp-group{color:#ffd166;font-size:8.5px;margin:4px 0 2px}' +
    '#dataContractBar .dcb-cmp-pick,#dataContractBar .dcb-cmp-live{display:flex;flex-wrap:wrap;gap:2px 5px;align-items:baseline;' +
      'font-variant-numeric:tabular-nums}' +
    '#dataContractBar .dcb-cmp-pick b,#dataContractBar .dcb-cmp-live b{color:#e8eef7}' +
    '#dataContractBar .dcb-cmp-pick em,#dataContractBar .dcb-cmp-live em{font-style:normal;color:#8fa3bd;font-size:8.5px}' +
    '#dataContractBar .dcb-detail{margin-top:5px;padding-top:5px;border-top:1px dashed rgba(255,255,255,.15);' +
      'max-height:230px;overflow:auto;color:#c7d4e6;font-size:11px;line-height:1.6}' +
    '#dataContractBar .dcb-row{display:flex;flex-wrap:wrap;gap:4px 10px;padding:2px 0;border-bottom:1px solid rgba(255,255,255,.05)}' +
    '#dataContractBar .dcb-row span:nth-child(1){min-width:120px;color:#9fb2ca}' +
    '#dataContractBar .dcb-row span:nth-child(2){min-width:80px}' +
    '#dataContractBar .dcb-st-ok{color:#5fd39a}#dataContractBar .dcb-st-warn{color:#ffb86b}' +
    '#dataContractBar .dcb-note{color:#93a6c0;flex:1;min-width:200px}' +
    '#dataContractBar .mkt-swap{font-size:11px;padding:3px 13px}' +
    '@media(max-width:720px){#dataContractBar{font-size:9px;line-height:1.32;padding:calc(2px + env(safe-area-inset-top,0px)) 7px 2px;margin:-8px -8px 4px;' +
      'border-radius:0;box-shadow:0 2px 10px rgba(0,0,0,.35)}' +
    '#dataContractBar .dcb-main{gap:1px 6px}' +
    '#dataContractBar .dcb-date{font-size:9.5px}' +
    '#dataContractBar .dcb-tag,#dataContractBar .dcb-next,#dataContractBar .dcb-cloud{font-size:8.5px}' +
    '#dataContractBar .dcb-btn{font-size:9.5px;padding:1px 7px}' +
    '#dataContractBar .dcb-mkt{gap:2px 4px;font-size:8.5px;margin-top:2px;padding-top:2px}#dataContractBar .mkt-time{display:none}' +
    '#dataContractBar .mkt-chip{padding:0 4px}#dataContractBar .mkt-chip i{font-size:8px}' +
    '#dataContractBar .mkt-lb[style]{display:none}' +
    '#dataContractBar .mkt-swap{font-size:9.5px;padding:1px 9px;order:-1;flex:0 0 auto;align-self:center}' +
    '#dataContractBar .dcb-hg-btn{height:16px;padding:0 5px;font-size:8.5px;gap:3px;order:-1;flex:0 0 auto}' +
    '#dataContractBar .dcb-cmp{max-height:58dvh}' +
    '#dataContractBar .dcb-detail{font-size:10px;max-height:50dvh}}' +
    '@media(prefers-reduced-motion:reduce){#dataContractBar .mkt-swap{animation:none}}';
  document.head.appendChild(css);
  // 昨日选 · 今日对照 通用样式（顶栏切换与平台05常驻卡片共用；红涨绿跌 + 大号涨跌幅/箭头）
  var cssCmp = document.createElement('style');
  cssCmp.textContent =
    /* 「⇄ 昨日选」按钮内：昨日选·今日对照（左定格 / 右实时同一行，概念 chips 一行，参考图二） */
    '.cmp-wrap{font-size:10px;line-height:1.45;color:#dbe4f0;width:100%}' +
    '.cmp-wrap .cmp-head{display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap;color:#cfe0ff;font-weight:750;font-size:12px;border-bottom:1px solid rgba(255,255,255,.1);padding-bottom:5px;margin-bottom:4px}' +
    '.cmp-wrap .cmp-date{color:#8fa3bd;font-weight:400;font-size:9.5px}' +
    '.cmp-wrap .cmp-sync{color:#ffd166;font-variant-numeric:tabular-nums;margin-left:4px}' +
    '.cmp-wrap .cmp-th,.cmp-wrap .cmp-foot{display:none}' +
    '.cmp-wrap .cmp-groups{display:block}' +
    '.cmp-wrap .cmp-grp{border:0;padding:0;background:none;min-width:0}' +
    '.cmp-wrap .cmp-group{color:#ffd166;font-size:12px;font-weight:700;margin:9px 0 3px;padding-left:8px;border-left:3px solid rgba(255,209,102,.65);letter-spacing:.1px;line-height:1.35}' +
    '.cmp-wrap .cmp-group .cmp-gmeta{display:none}' +
    '.cmp-wrap .cmp-row{display:grid;grid-template-columns:minmax(0,1.3fr) minmax(0,1fr);gap:2px 8px;padding:6px 0 5px;border-bottom:1px solid rgba(255,255,255,.06);align-items:center;min-width:0}' +
    '.cmp-wrap .cmp-grp .cmp-row:last-child{border-bottom:0}' +
    '.cmp-wrap .cmp-pick{display:flex;flex-wrap:wrap;gap:1px 5px;align-items:baseline;min-width:0}' +
    '.cmp-wrap .cmp-pick b{color:#e8eef7;font-size:15px;font-weight:760;line-height:1.2}' +
    '#dataContractBar .dcb-cmp .cmp-wrap .cmp-pick.ref-only b{color:#5da9ff}' +
    '.cmp-wrap .cmp-pick em{font-style:normal;color:#8fa3bd;font-size:9.5px;line-height:1.2}' +
    '.cmp-wrap .cmp-live{display:flex;flex-wrap:wrap;gap:1px 5px;align-items:baseline;justify-content:flex-end;font-variant-numeric:tabular-nums;min-width:0}' +
    '.cmp-wrap .cmp-px{font-size:15px;font-weight:720;letter-spacing:-.1px;line-height:1.2}' +
    '.cmp-wrap .cmp-chg{display:inline-flex;align-items:center;font-size:13px;font-weight:650;letter-spacing:-.2px;line-height:1.15}' +
    '.cmp-wrap .cmp-chg i{font-style:normal;font-size:15px;line-height:1;margin-right:1px;transform:translateY(-.5px)}' +
    '.cmp-wrap .c-up{color:#e0746e}' +
    '.cmp-wrap .c-down{color:#5abc92}' +
    '.cmp-wrap .c-flat{color:#a9b8cc}' +
    '.cmp-wrap .cmp-cg{grid-column:1/-1;margin:2px 0 0;min-width:0}' +
    '.cmp-wrap .cmp-cg .concept-groups{display:flex;flex-direction:row;flex-wrap:wrap;align-items:center;gap:2px 6px;margin-top:0}' +
    '.cmp-wrap .cmp-cg .cg{display:flex;align-items:center;gap:2px;min-width:0}' +
    '.cmp-wrap .cmp-cg .cg-label{display:none}' +
    '.cmp-wrap .cmp-cg .cg-tags{display:flex;flex-wrap:wrap;gap:3px}' +
    '.cmp-wrap .cmp-cg .concept-tag{font-size:9px;line-height:1.3;padding:1px 5px;border-radius:4px}' +
    '.cmp-wrap .cmp-cg .concept-tag b{font-size:8px;margin-left:3px;font-weight:600}' +
    '.cmp-wrap .cmp-cg .rail-empty{font-size:9px}' +
    '.cmp-wrap.wide .cmp-groups{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;align-items:start}' +
    '.cmp-wrap.wide .cmp-grp{border:1px solid rgba(255,255,255,.08);border-radius:10px;padding:4px 11px 6px;background:rgba(10,16,28,.42)}' +
    '.cmp-wrap.wide .cmp-grp .cmp-group{margin-top:6px}' +
    '.cmp-wrap.wide .cmp-grp .cmp-row{grid-template-columns:1fr;gap:1px;padding:7px 0;align-items:start}' +
    '@media(max-width:720px){' +
      '.cmp-wrap .cmp-row{grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:1px 4px;padding:6px 0 5px}' +
      '.cmp-wrap .cmp-pick b{font-size:13px}' +
      '.cmp-wrap .cmp-pick em{font-size:8.5px}' +
      '.cmp-wrap .cmp-px{font-size:13px}' +
      '.cmp-wrap .cmp-chg{font-size:11.5px}' +
      '.cmp-wrap .cmp-chg i{font-size:13.5px}' +
      '.cmp-wrap .cmp-cg .concept-groups{gap:2px 4px}' +
      '.cmp-wrap .cmp-cg .concept-tag{font-size:8px;padding:1px 3px}' +
      '.cmp-wrap .cmp-cg .concept-tag b{font-size:7.5px;margin-left:2px}' +
      '.cmp-wrap.wide .cmp-groups{display:block}' +
      '.cmp-wrap.wide .cmp-grp{border:0;padding:0;background:none}' +
      '.cmp-wrap.wide .cmp-grp .cmp-row{grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:1px 4px}' +
    '}';
  document.head.appendChild(cssCmp);

  // ---- 大盘指数红绿图标 + 最强板块前3 实时图标 + 昨日选·今日对照 ----
  var mktKind = 'industry';   // industry=行业前3 / concept=概念前3
  var mktData = null;
  var cmpOpen = false;        // 与板块榜原地切换「昨日选·今日对照」
  var cmpCache = null;        // {pickDate, t5Date, t5, compDate, comp}
  var cmpLoading = false;
  var cmpQtCodes = [];        // 对照名单个股代码（独立拉取腾讯实时行情）
  var cmpExtraQuotes = {};
  function sgnPct(v) { return (v > 0 ? '+' : '') + Number(v).toFixed(2) + '%'; }
  function chipCls(dir) { return dir === 'up' ? 'm-up' : (dir === 'down' ? 'm-down' : 'm-flat'); }
  function arrow(dir) { return dir === 'up' ? '▲' : (dir === 'down' ? '▼' : '▬'); }
  function cmpNum(v) { var n = Number(v); return isFinite(n) ? n : 0; }
  function cmpRowHtml(x, basePrice, tag, isRefOnly) {
    var sc = (x.score != null && x.score !== '') ? ' · ' + (x.score_label || '评分') + ' ' + cmpNum(x.score).toFixed(x.score_dp != null ? x.score_dp : 2) : '';
    var cg = (typeof window.__conceptHTML === 'function') ? window.__conceptHTML(x.code) : '';
    return '<div class="cmp-row" data-cmp-code="' + escAttr(x.code) + '" data-cmp-base="' + cmpNum(basePrice).toFixed(2) + '"' + (isRefOnly ? ' data-cmp-ref-only="1"' : '') + '>' +
      '<span class="cmp-pick' + (isRefOnly ? ' ref-only' : '') + '"><b>' + escAttr(x.name) + '</b>' +
      '<em>' + (tag ? escAttr(tag) + ' · ' : '') + '定格 ' + cmpNum(basePrice).toFixed(2) + sc + '</em></span>' +
      '<span class="cmp-live" data-cmp-live="' + escAttr(x.code) + '">行情读取中…</span>' +
      (cg ? '<div class="cmp-cg">' + cg + '</div>' : '') + '</div>';
  }
  function cmpBoxHtml(wide) {
    var w = wide ? ' wide' : '';
    if (!cmpCache) return '<div class="cmp-wrap' + w + '"><div class="cmp-loading">昨日选股定格数据加载中…</div></div>';
    var h = '<div class="cmp-wrap' + w + '">' +
      '<div class="cmp-head"><span>昨日选 · 今日对照</span>' +
      '<span class="cmp-date">定格 ' + escAttr(cmpCache.pickDate || '--') + ' 收盘选出 ｜ 今日实时（红涨绿跌 · 每 3 秒同步）<span class="cmp-sync" data-cmp-sync></span></span></div>' +
      '<div class="cmp-th"><span>昨日定格（选出日收盘）</span><span>今日实时（腾讯行情）</span></div>';
    var t5 = cmpCache.t5 || [], ref = cmpCache.ref || [], seen = {}, refOnly = [];
    t5.forEach(function (x) { seen[String(x.code || '')] = 1; });
    ref.forEach(function (x) {
      var c = String(x.code || '');
      if (c && !seen[c]) { seen[c] = 1; refOnly.push(x); }
    });
    h += '<div class="cmp-groups">';
    if (t5.length || refOnly.length) {
      var refNote = refOnly.length ? (' + 参考组不同 ' + refOnly.length + ' 只·蓝色标名') : (ref.length ? ' · 参考组 ' + ref.length + ' 只全重合' : '');
      h += '<div class="cmp-grp"><div class="cmp-group">每日五股 Top5 × 参考组 · ' + escAttr(cmpCache.t5Date) + ' 选出（基准 ' + t5.length + ' 只' + refNote + '）</div>';
      h += t5.map(function (x) { return cmpRowHtml(x, x.base_close, x.board || ''); }).join('');
      h += refOnly.map(function (x) { return cmpRowHtml(x, x.base_close, x.board || '参考组', true); }).join('');
      h += '</div>';
    }
    if (cmpCache.comp && cmpCache.comp.length) {
      h += '<div class="cmp-grp"><div class="cmp-group">互补方案五股 · ' + escAttr(cmpCache.compDate) + ' 选出（' + cmpCache.comp.length + ' 只）</div>';
      h += cmpCache.comp.map(function (x) { return cmpRowHtml(x, x.price, x.sector || ''); }).join('') + '</div>';
    }
    if (!t5.length && !refOnly.length && (!cmpCache.comp || !cmpCache.comp.length)) h += '<div class="cmp-grp"><div class="cmp-group">暂无昨日选股定格数据</div></div>';
    h += '</div>';
    h += '<div class="cmp-foot">红涨绿跌（A 股口径）：▲ 红＝较昨收上涨，▼ 绿＝较昨收下跌。蓝色股票名＝参考组选出且不同于每日五股，已并入基准列表；重合票不重复展示。每只个股附相关概念（同花顺核实分类）与关联热点概念（板块当日真实涨幅）。行情 3 秒轮询、页面 1 秒刷新，停牌或未开盘显示最近成交价。</div>';
    return h + '</div>';
  }
  function cmpQtPrefix(code) { return /^(6|9)/.test(String(code)) ? 'sh' + code : 'sz' + code; }
  function cmpApplyQuotes() {
    var map = {};
    cmpQtCodes.forEach(function (code) {
      var raw = window['v_' + cmpQtPrefix(code)];
      if (!raw) return;
      var f = String(raw).split('~');
      if (f.length < 50) return;
      map[code] = { price: cmpNum(f[3]), prevClose: cmpNum(f[4]), pct: cmpNum(f[32]),
                    turnover: cmpNum(f[38]), volumeRatio: cmpNum(f[49]), time: f[30] };
    });
    cmpExtraQuotes = map;
    refreshCmpLive();
  }
  function cmpFetchQuotes() {
    if (!cmpQtCodes.length) return;
    var s = document.createElement('script'), done = false;
    var finish = function () { if (done) return; done = true; if (s.parentNode) s.remove(); cmpApplyQuotes(); };
    s.src = 'https://qt.gtimg.cn/q=' + cmpQtCodes.map(cmpQtPrefix).join(',') + '&_=' + Date.now();
    s.onload = finish; s.onerror = finish;
    document.head.appendChild(s);
    setTimeout(finish, 4000);
  }
  function cmpLiveHTML(q, base) {
    var pct = cmpNum(q.pct), price = cmpNum(q.price);
    var diff = base > 0 ? (price - base) / base * 100 : null;
    var dir = pct > 0 ? 'up' : (pct < 0 ? 'down' : 'flat');
    var cls = dir === 'up' ? 'c-up' : (dir === 'down' ? 'c-down' : 'c-flat');
    return '<span class="cmp-px ' + cls + '">' + price.toFixed(2) + '</span>' +
      '<span class="cmp-chg ' + cls + '"><i>' + arrow(dir) + '</i>' + sgnPct(pct) + '</span>';
  }
  function refreshCmpLive() {
    var qs = window.__LIVE_QUOTES__ || {};
    var els = document.querySelectorAll('[data-cmp-live]');
    if (!els.length) return;
    var got = 0, stamp = '';
    els.forEach(function (el) {
      var code = el.getAttribute('data-cmp-live');
      var row = el.parentNode;
      var base = cmpNum(row && row.getAttribute('data-cmp-base'));
      var q = qs[code] || cmpExtraQuotes[code];
      if (!q || !(cmpNum(q.price) > 0)) { if (!el.innerHTML || /读取中/.test(el.textContent)) el.textContent = '行情读取中…'; return; }
      got++;
      if (!stamp && q.time) stamp = String(q.time);
      el.innerHTML = cmpLiveHTML(q, base);
    });
    if (got) {
      var now = new Date();
      var t = (now.getHours() < 10 ? '0' : '') + now.getHours() + ':' + (now.getMinutes() < 10 ? '0' : '') + now.getMinutes() + ':' + (now.getSeconds() < 10 ? '0' : '') + now.getSeconds();
      document.querySelectorAll('[data-cmp-sync]').forEach(function (s) { s.textContent = '同步 ' + t; });
    }
  }
  var cmpTries = 0;
  function buildCmp() {
    if (cmpLoading) return;
    cmpLoading = true;
    cmpCache = { pickDate: '', t5Date: '', t5: [], compDate: '', comp: [], refDate: '', ref: [] };
    var reqs = [];
    // 1) 每日五股 Top5 昨日定格名单：优先复用主页面 t5Preds
    var __p = null;
    try { __p = window.__T5_PREDS__ ? window.__T5_PREDS__() : null; } catch (e) {}
    if (Array.isArray(__p) && __p.length) {
      var td = (mktData && mktData.quote_date) || '';
      var due = __p.filter(function (p) { return p && Array.isArray(p.picks) && p.picks.length && (!td || String(p.target_date) === td); });
      var last = due.length ? due[due.length - 1] : __p.filter(function (p) { return p && Array.isArray(p.picks) && p.picks.length; }).slice(-1)[0];
      if (last) {
        cmpCache.t5Date = last.base_date || '';
        cmpCache.t5 = last.picks.map(function (p) {
          return { code: p.code, name: p.name, base_close: p.base_close, board: p.board, score: p.prob };
        });
      }
    } else {
      reqs.push(fetch('data/top5_log.json?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null; }).then(function (j) {
        var ps = (j && j.predictions) || [];
        var td = (mktData && mktData.quote_date) || '';
        var due = ps.filter(function (p) { return p && Array.isArray(p.picks) && p.picks.length && (!td || String(p.target_date) === td); });
        var last = due.length ? due[due.length - 1] : ps.filter(function (p) { return p && Array.isArray(p.picks) && p.picks.length; }).slice(-1)[0];
        if (last) {
          cmpCache.t5Date = last.base_date || '';
          cmpCache.t5 = last.picks.map(function (p) {
            return { code: p.code, name: p.name, base_close: p.base_close, board: p.board, score: p.prob };
          });
        }
      }).catch(function () {}));
    }
    // 2) 互补方案五股昨日定格名单
    reqs.push(fetch('/api/enhance/comp?t=' + Date.now(), { cache: 'no-store' }).then(function (r) { return r.ok ? r.json() : null; }).then(function (j) {
      var d = (j && j.data) || {};
      cmpCache.compDate = d.data_date || '';
      cmpCache.comp = (d.quant_top || []).map(function (x) {
        return { code: x.code, name: x.name, price: x.price, sector: x.sector, score: x.score };
      });
    }).catch(function () {}));
    Promise.all(reqs).then(function () {
      cmpLoading = false;
      // 3) 参考组五股（昨日选出、今日验证）：来自注入的 __REF_GROUP__ 日志
      try {
        var _rg = window.__REF_GROUP__, _es = (_rg && Array.isArray(_rg.entries)) ? _rg.entries : [];
        var _tdq = (mktData && mktData.quote_date) || '';
        var _re = null;
        for (var _i = _es.length - 1; _i >= 0; _i--) {
          var _ent = _es[_i];
          if (_ent && _ent.variants && (_ent.variants.allA || _ent.variants.main_board) &&
              (!_tdq || !_ent.target_date || String(_ent.target_date) <= _tdq)) { _re = _ent; break; }
        }
        if (_re) {
          var _ver = _re.variants.allA || _re.variants.main_board;
          var _rp = (_ver.picks || []).slice(0, 5);
          cmpCache.refDate = _re.base_date || '';
          cmpCache.ref = _rp.map(function (p) {
            return { code: p.code, name: p.name,
              base_close: p.base_close != null ? p.base_close : p.close,
              board: p.board || '', score: p.final_score != null ? p.final_score : (p.score != null ? p.score : p.prob),
              score_label: '综合', score_dp: 3 };
          });
        }
      } catch (e) {}
      cmpCache.pickDate = cmpCache.t5Date || cmpCache.refDate || cmpCache.compDate || '';
      var seen = {};
      cmpQtCodes = [];
      (cmpCache.t5 || []).concat(cmpCache.ref || [], cmpCache.comp || []).forEach(function (x) {
        var c = String(x.code || '');
        if (c && !seen[c]) { seen[c] = 1; cmpQtCodes.push(c); }
      });
      var box = document.getElementById('dcbCmpBox');
      if (box) box.innerHTML = cmpBoxHtml(false);
      document.querySelectorAll('#cmpCardBody,[data-cmp-body]').forEach(function (c) { c.innerHTML = cmpBoxHtml(true); });
      refreshCmpLive();
      cmpFetchQuotes();
      // 主页面 t5Preds 可能晚于本脚本就绪：暂空时短延迟重试（最多 6 次）
      if (!cmpCache.t5.length && cmpTries < 6) {
        cmpTries++;
        setTimeout(function () { buildCmp(); }, 4000);
      }
    });
  }
  function renderMkt(d) {
    var el = document.getElementById('dcbMkt');
    if (!el || !d || !d.ok) return;
    mktData = d;
    el.style.display = '';
    var h = '<span class="mkt-lb" title="' + escAttr(d.mode_label || '') + ' · 行情日期 ' + escAttr(d.quote_date || '') +
      (d.live ? '' : '（非盘中实时，为最近交易行情定格）') + '">' +
      '<i class="mkt-dot ' + (d.live ? 'live' : 'frozen') + '"></i>' + (d.live ? '实时' : '收盘') + '</span>';
    // 大盘指数：红涨绿跌 ▲▼ 图标
    (d.indices || []).forEach(function (ix) {
      h += '<span class="mkt-chip ' + chipCls(ix.dir) + '" title="' + escAttr(ix.name) + ' ' +
        Number(ix.price).toFixed(2) + '（' + (ix.change >= 0 ? '+' : '') + Number(ix.change).toFixed(2) +
        '）· ' + escAttr(ix.quote_time || '') + '">' +
        '<i>' + escAttr(ix.short || ix.name) + '</i>' + arrow(ix.dir) + sgnPct(ix.pct) + '</span>';
    });
    // 交换按钮：与板块榜原地切换「昨日选·今日对照」
    h += '<span class="mkt-swap' + (cmpOpen ? ' on' : '') + '" data-mkt-swap="1" title="昨日选·今日对照：把昨日定格个股与今日实时并排，点击与板块榜切换">' +
      (cmpOpen ? '⇄ 板块榜' : '⇄ 昨日选') + '</span>';
    // 两个带色入口：紧邻「⇄ 板块榜」，复用页面既有弹层事件
    h += '<button class="dcb-hg-btn" data-hg-open="top5" type="button" title="打开 AI 命中规律参考组">AI命中规律参考组</button>' +
      '<button class="dcb-hg-btn af" data-af-open="1" type="button" title="打开 AI 预测">AI 预测</button>';
    if (cmpOpen) {
      h += '<div class="dcb-cmp" id="dcbCmpBox">' + cmpBoxHtml() + '</div>';
      el.innerHTML = h;
      if (!cmpCache) buildCmp(); else refreshCmpLive();
      return;
    }
    // 最强板块前3：实时圆点 + 名次图标 + 红涨绿跌
    var list = (mktKind === 'concept' ? d.concept : d.industry) || [];
    h += '<span class="mkt-lb" style="margin-left:2px" title="板块涨幅榜行情时间 ' + escAttr(d.quote_time_max || '') + '（每30秒自动刷新）">板块</span>' +
      '<span class="mkt-tab ' + (mktKind === 'industry' ? 'on' : '') + '" data-mkt-kind="industry">行业</span>' +
      '<span class="mkt-tab ' + (mktKind === 'concept' ? 'on' : '') + '" data-mkt-kind="concept">概念</span>';
    list.slice(0, 3).forEach(function (b, idx) {
      h += '<span class="mkt-chip rk' + (idx + 1) + ' ' + chipCls(b.dir) + '" title="第' + (idx + 1) +
        '强板块：' + escAttr(b.name) + ' ' + sgnPct(b.pct) + ' · 领涨 ' + escAttr(b.leader || '—') +
        (b.leader_pct != null ? ' (' + sgnPct(b.leader_pct) + ')' : '') +
        ' · 行情时间 ' + escAttr(b.quote_time || '') + '">' +
        '<i class="mkt-rk">' + (idx + 1) + '</i>' + (idx === 0 ? '<span style="color:#ffd166;font-size:8px">★</span>' : '') +
        escAttr(b.name.replace('Ⅱ', '')) + ' ' + arrow(b.dir) + sgnPct(b.pct) + '</span>';
    });
    h += '<span class="mkt-time">' + escAttr(mmdd(d.quote_date)) + ' ' +
      escAttr(String(d.quote_time_max || '').slice(11, 16)) + '</span>';
    el.innerHTML = h;
  }
  function loadMkt() {
    try {
      fetch('/api/ext/market-pulse?t=' + Date.now(), { cache: 'no-store' })
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (d) { if (d && d.ok) renderMkt(d); })
        .catch(function () {});
    } catch (e) {}
  }

  function mount() {
    if (!document.body || document.getElementById('dataContractBar')) return;
    document.body.insertBefore(box, document.body.firstChild);
    var mktEl = document.getElementById('dcbMkt');
    if (mktEl) mktEl.addEventListener('click', function (e) {
      var t = e.target && e.target.getAttribute ? e.target.getAttribute('data-mkt-kind') : null;
      var sw = e.target && e.target.getAttribute ? e.target.getAttribute('data-mkt-swap') : null;
      if (sw) { cmpOpen = !cmpOpen; if (cmpOpen && !cmpCache) buildCmp(); if (mktData) renderMkt(mktData); return; }
      if (t && t !== mktKind) { mktKind = t; if (mktData) renderMkt(mktData); }
    });
    loadMkt();
    buildCmp();
    setInterval(loadMkt, 30000);
    setInterval(function () { refreshCmpLive(); }, 1000);
    setInterval(function () { cmpFetchQuotes(); }, 3000);
    // 全屏：支持 Fullscreen API 的浏览器直接切换；iPhone Safari 引导添加到主屏获得全屏
    var fb = document.getElementById('dcbFull');
    if (fb) {
      var root = document.documentElement;
      var reqFS = root.requestFullscreen || root.webkitRequestFullscreen || root.msRequestFullscreen;
      var isFS = function () { return !!(document.fullscreenElement || document.webkitFullscreenElement || document.msFullscreenElement); };
      var updFS = function () {
        fb.textContent = isFS() ? '⛶ 退出全屏' : '⛶ 全屏';
        document.documentElement.style.setProperty('--fs-on', isFS() ? '1' : '0');
      };
      fb.addEventListener('click', function () {
        if (!reqFS) {
          var tip = document.createElement('div');
          tip.textContent = '当前浏览器不支持网页全屏按钮：请点浏览器「分享」→「添加到主屏幕」，从主屏图标打开即为全屏；安卓 Chrome 也可直接点全屏。';
          tip.style.cssText = 'position:fixed;left:50%;bottom:calc(18px + env(safe-area-inset-bottom,0px));transform:translateX(-50%);max-width:88vw;padding:9px 13px;border-radius:9px;background:#1b2436;border:1px solid #3a4a68;color:#dbe4f0;font-size:11px;line-height:1.6;z-index:100002;box-shadow:0 10px 30px rgba(0,0,0,.5)';
          document.body.appendChild(tip);
          setTimeout(function () { try { tip.parentNode.removeChild(tip); } catch (e) {} }, 4200);
          return;
        }
        if (isFS()) {
          (document.exitFullscreen || document.webkitExitFullscreen || document.msExitFullscreen || function () {}).call(document);
        } else {
          try { var pr = reqFS.call(root); if (pr && pr.catch) pr.catch(function () {}); } catch (e) {}
        }
      });
      document.addEventListener('fullscreenchange', updFS);
      document.addEventListener('webkitfullscreenchange', updFS);
      updFS();
    }
    var btn = document.getElementById('dcbToggle');
    if (btn) btn.addEventListener('click', function () {
      var d = document.getElementById('dcbDetail');
      var show = d.style.display === 'none';
      if (show && !d.dataset.filled) {
        var rows = (A.items || []).map(function (x) {
          var st = String(x.status || '');
          var cls = (st === 'ok') ? 'dcb-st-ok' : 'dcb-st-warn';
          var note = (x.note || '');
          if (LM && x.key === 'replica_consistency') {
            st = 'ok'; cls = 'dcb-st-ok';
            note = rtxt;
          }
          return '<div class="dcb-row"><span>' + (x.label || x.key || '') + '</span>' +
            '<span>数据日期 ' + (x.date || '缺失') + '</span>' +
            '<span class="' + cls + '">' + st + '/应 ' + (x.expected || '—') + '</span>' +
            '<span class="dcb-note">' + note + '</span></div>';
        }).join('');
        var dvRows = '';
        if (D.verification_date) {
          dvRows += '<div class="dcb-row"><span>隔天核验：' + D.verification_date +
            '（' + (D.objective || 'next_open_to_close_up') + '，' + (D.data_source || '') + '）</span>' +
            '<span class="dcb-note">选出 ' + ((D.top5 && D.top5.base_date) || '—') +
            ' → 核验 ' + D.verification_date + ' · ' + (D.quote_date || '') + ' 行情 ' + (D.quote_count || 0) + ' 只</span></div>';
          ['allA', 'main_board'].forEach(function (k) {
            var v = V5[k]; if (!v || !v.rows) return;
            dvRows += '<div class="dcb-row"><span>' + (k === 'allA' ? '每日五股·全A' : '每日五股·主板') +
              '</span><span>' + fmtSum(v.summary) + '</span><span class="dcb-note">' +
              v.rows.map(function (r) {
                return (r.name || r.code) + ' ' +
                  (r.ret_la === null || r.ret_la === undefined ? '缺行情' :
                    (r.ret_la >= 0 ? '+' : '') + r.ret_la.toFixed(2) + '%' + (r.hit ? '✓' : '✗'));
              }).join('｜') + '</span></div>';
          });
          if (rgeLast) {
            ['allA', 'main_board'].forEach(function (k) {
              var o = (rgeLast.outcome || {})[k] || {};
              if (!o.rows || !o.rows.length) return;
              dvRows += '<div class="dcb-row"><span>参考组（影子层）·' + (k === 'allA' ? '全A' : '主板') +
                '</span><span>' + refSum(k) + '</span><span class="dcb-note">' +
                (rgeLast.base_date + ' 盘后选出 → ' + rgeLast.target_date + ' 核验：' +
                  o.rows.map(function (r) {
                    return (r.name || r.code) + ' ' +
                      (r.ret_la === null || r.ret_la === undefined ? '缺行情' :
                        (r.ret_la >= 0 ? '+' : '') + Number(r.ret_la).toFixed(2) + '%' + ((r.hit || r.up_la) ? '✓' : '✗'));
                  }).join('｜')) + '</span></div>';
            });
          }
          var intr = D.intraday || {};
          ['pick945', 'pick1315'].forEach(function (k) {
            var x = intr[k]; if (!x) return;
            dvRows += '<div class="dcb-row"><span>' + k.toUpperCase() + ' 时点内验证</span>' +
              '<span class="' + (x.status === 'ok' ? 'dcb-st-ok' : 'dcb-st-warn') + '">' +
              (x.status === 'ok' ? fmtSum({ n: x.summary && x.summary.n, hit: x.summary && x.summary.hit,
                avg_return_la: x.summary && x.summary.avg_return }) : x.status) + '</span>' +
              '<span class="dcb-note">' + (x.note || (x.objective || '')) + '</span></div>';
          });
        }
        var gapRows = gaps.map(function (g) {
          return '<div class="dcb-row"><span class="dcb-st-warn">' + (g.label || g.key) +
            ' · ' + (LM ? '本地镜像未含' : '上游未产出') + '</span><span>应 ' + g.expected_date + ' / 最新 ' + (g.last_date || '无') +
            '</span><span class="dcb-note">' + (g.note || '') + '</span></div>';
        }).join('');
        var lmProblems = LM ? (A.problems || []).filter(function (p) {
          return !/云端交叉比对|双副本待收盘定格后核验/.test(String(p));
        }) : (A.problems || []);
        d.innerHTML = '<div class="dcb-row"><span>核验规则：' + (C.rule || '') + '</span></div>' +
          (LM ? '<div class="dcb-row"><span>本地镜像：' + escAttr(rtxt) + ' · 源 ' +
            escAttr(MC.manifest || 'snapshot/mirror/MANIFEST.json') + ' · 上游已彻底断开</span></div>' : '') +
          '<div class="dcb-row"><span>版本化：' + (V.scheme || '') + ' · 当前版本 ' +
            (V.active_version || '—') + ' · ' + (V.subsecond_policy || '') + '</span></div>' +
          (LM ? '' : '<div class="dcb-row"><span>双备份：' + rtxt + ' · 保留 ' + vdays + '/' + vkeep +
            ' 交易日 · ' + ((R.local_check && R.local_check.checked) || 0) + ' 份文件已哈希核验</span></div>') +
          (auxOld.length ? '<div class="dcb-row"><span class="dcb-st-warn">历史归档已隔离：' +
            auxOld.map(function (x) { return x.label + '（' + x.internal_date + '）'; }).join('、') +
            '</span><span class="dcb-note">仅留档，不参与当前选股与核验</span></div>' : '') +
          (auxMiss.length ? '<div class="dcb-row"><span class="dcb-st-warn">' + (LM ? '本地镜像未含：' : '上游未产出：') +
            auxMiss.map(function (x) { return x.label + '（应 ' + x.expected_date + ' / 最新 ' + x.internal_date + '）'; }).join('、') +
            '</span></div>' : '') +
          dvRows + gapRows + rows +
          (lmProblems.length ? '<div class="dcb-row"><span class="dcb-st-warn">未符合项：' +
            lmProblems.join('；') + '</span></div>' : '');
        d.dataset.filled = '1';
      }
      d.style.display = show ? '' : 'none';
      btn.textContent = show ? '收起' : '明细';
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', mount);
  else mount();
})();
