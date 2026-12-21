(function (global) {
  'use strict';

  const SVGS = {
    radar: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="4"/><path d="M12 3v3M12 12l6-4"/></svg>',
    windy: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9.59 4.59A2 2 0 1 1 11 8H2m10.59 11.41A2 2 0 1 0 14 16H2m15.73-8.27A2.5 2.5 0 1 1 19.5 12H2"/></svg>',
    refresh: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-2.64-6.36"/><polyline points="21 3 21 9 15 9"/></svg>',
    chart: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 3v18h18"/><rect x="7" y="10" width="3" height="7"/><rect x="12" y="6" width="3" height="11"/><rect x="17" y="13" width="3" height="4"/></svg>',
    download: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>',
    back: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="15 18 9 12 15 6"/><line x1="9" y1="12" x2="21" y2="12"/></svg>',
    alert: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M10.29 3.86L1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/><line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>',
    check: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="20 6 9 17 4 12"/></svg>',
    ext: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" style="width:11px;height:11px;"><path d="M18 13v6a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h6"/><polyline points="15 3 21 3 21 9"/><line x1="10" y1="14" x2="21" y2="3"/></svg>'
  };

  const QUICK_BASES = ['VTBD', 'VTBS', 'VTCC', 'VTSP', 'VTSS', 'VTSM'];
  const INTL_QUICK_BASES = ['WMKK', 'WSSS', 'VVTS', 'VVNB', 'VMMC', 'ZGHA', 'ZUCK', 'VYYY'];

  const REGION_BY_ICAO = {
    VTBD: 'Bangkok Metropolitan', VTBS: 'Bangkok Metropolitan',
    VTCC: 'Northern Region', VTCT: 'Northern Region', VTCN: 'Northern Region', VTCL: 'Northern Region', VTPP: 'Northern Region',
    VTUK: 'Northeastern Region (Isan)', VTUD: 'Northeastern Region (Isan)', VTUU: 'Northeastern Region (Isan)',
    VTUV: 'Northeastern Region (Isan)', VTUO: 'Northeastern Region (Isan)', VTUL: 'Northeastern Region (Isan)',
    VTUI: 'Northeastern Region (Isan)', VTUW: 'Northeastern Region (Isan)',
    VTPH: 'Southern Region', VTSP: 'Southern Region', VTSG: 'Southern Region', VTSS: 'Southern Region',
    VTSB: 'Southern Region', VTSM: 'Southern Region', VTST: 'Southern Region', VTSF: 'Southern Region',
    VTSR: 'Southern Region', VTSE: 'Southern Region', VTSC: 'Southern Region'
  };

  const ALIASES = { VTSK: 'VTSF', VTSN: 'VTSC' };
  const INTL_ALIASES = { MWKP: 'WMKP', VDPP: 'VDTI', VDSI: 'VDTI', VDSR: 'VDSA' };

  function normalizeIntlIcao(code) {
    const clean = String(code || '').trim().toUpperCase();
    return INTL_ALIASES[clean] || clean;
  }

  const API_BASE = (global.location && global.location.protocol === 'file:') ? 'http://localhost:8080' : '';

  function apiUrl(path) {
    if (!path) return API_BASE || '';
    return path.charAt(0) === '/' ? (API_BASE + path) : path;
  }

  function pad2(n) {
    return n < 10 ? '0' + n : String(n);
  }

  function escapeHtml(str) {
    return String(str == null ? '' : str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  function formatRelativeAge(tsMs, nowMs) {
    const ref = nowMs === undefined ? Date.now() : nowMs;
    if (!tsMs || isNaN(tsMs)) return 'unknown age';
    const diffSec = Math.max(0, Math.floor((ref - tsMs) / 1000));
    if (diffSec < 60) return diffSec + 's ago';
    const diffMin = Math.floor(diffSec / 60);
    if (diffMin < 60) return diffMin + 'm ago';
    const diffHr = Math.floor(diffMin / 60);
    if (diffHr < 48) return diffHr + 'h ' + (diffMin % 60) + 'm ago';
    return Math.floor(diffHr / 24) + 'd ago';
  }

  function getFormattedTimes(dateObj) {
    const d = dateObj || new Date();
    const uh = pad2(d.getUTCHours());
    const um = pad2(d.getUTCMinutes());
    const us = pad2(d.getUTCSeconds());
    const bkk = new Date(d.getTime() + 7 * 3600000);
    const bh = pad2(bkk.getUTCHours());
    const bm = pad2(bkk.getUTCMinutes());
    const bs = pad2(bkk.getUTCSeconds());
    return {
      utcStr: uh + ':' + um + ':' + us + ' UTC',
      ltStr: bh + ':' + bm + ':' + bs + ' BKK (UTC+7)',
      zulu: uh + um + 'Z',
      bkkShort: bh + ':' + bm + ' LT'
    };
  }

  function getActiveTafCycleInfo(now) {
    const d = now || new Date();
    const curH = d.getUTCHours();
    const curM = d.getUTCMinutes();
    let cycleH = 23;
    let nextH = 5;
    if (curH >= 5 && curH < 11) { cycleH = 5; nextH = 11; }
    else if (curH >= 11 && curH < 17) { cycleH = 11; nextH = 17; }
    else if (curH >= 17 && curH < 23) { cycleH = 17; nextH = 23; }
    const diffMin = nextH > curH ? (nextH - curH) * 60 - curM : (nextH + 24 - curH) * 60 - curM;
    return {
      cycleH: cycleH,
      nextH: nextH,
      issueCycleZulu: pad2(cycleH) + '00Z',
      nextCycleZulu: pad2(nextH) + '00Z',
      countdown: Math.floor(diffMin / 60) + 'h ' + pad2(diffMin % 60) + 'm'
    };
  }

  function isOperationalWindow(dateObj) {
    const h = dateObj.getUTCHours();
    const m = dateObj.getUTCMinutes();
    if (h >= 22) return !(h === 22 && m < 10);
    if (h < 12) return true;
    if (h === 12) return m <= 10;
    return false;
  }

  function resolveClosestDayUtc(dayNum, hourNum, minNum, refDate) {
    const ref = refDate || new Date();
    const y = ref.getUTCFullYear();
    const m = ref.getUTCMonth();
    let bestMs = null;
    let bestDiff = Infinity;
    for (let monthOffset = -1; monthOffset <= 1; monthOffset++) {
      const base = new Date(Date.UTC(y, m + monthOffset, 1, 0, 0, 0));
      const cand = new Date(Date.UTC(base.getUTCFullYear(), base.getUTCMonth(), dayNum, 0, 0, 0));
      if (cand.getUTCMonth() !== base.getUTCMonth()) continue;
      const ms = cand.getTime() + (hourNum || 0) * 3600000 + (minNum || 0) * 60000;
      const diff = Math.abs(ms - ref.getTime());
      if (diff < bestDiff) {
        bestDiff = diff;
        bestMs = ms;
      }
    }
    return bestMs;
  }

  function resolveTafDayUtc(dayNum, hourNum, minNum, anchorUtcMs, refDate) {
    if (anchorUtcMs !== null && anchorUtcMs !== undefined) {
      const a = new Date(anchorUtcMs);
      const ay = a.getUTCFullYear();
      const am = a.getUTCMonth();
      const ad = a.getUTCDate();
      for (let offset = -2; offset <= 5; offset++) {
        const cand = new Date(Date.UTC(ay, am, ad + offset, 0, 0, 0));
        if (cand.getUTCDate() === dayNum) {
          return cand.getTime() + (hourNum || 0) * 3600000 + (minNum || 0) * 60000;
        }
      }
    }
    return resolveClosestDayUtc(dayNum, hourNum || 0, minNum || 0, refDate);
  }

  function parseObsAgeHours(rawText, nowDate) {
    if (!rawText || /\bNIL\b/i.test(rawText)) return null;
    const m = rawText.match(/\b(\d{2})(\d{2})(\d{2})Z\b/);
    if (!m) return null;
    const ref = nowDate || new Date();
    const obsUtc = resolveClosestDayUtc(parseInt(m[1], 10), parseInt(m[2], 10), parseInt(m[3], 10), ref);
    if (obsUtc === null) return null;
    return (ref.getTime() - obsUtc) / 3600000;
  }

  function parseMetarVisibility(rawM, mData) {
    if (rawM && /\bCAVOK\b/i.test(rawM)) return 9999;
    if (rawM) {
      const obsOnly = rawM.split(/\b(?:NOSIG|BECMG|TEMPO|RMK)\b/i)[0];
      const visMatch = obsOnly.match(/\b(?:\d{3}|VRB)\d{2,3}(?:G\d{2,3})?KT(?:\s+\d{3}V\d{3})?\s+(\d{4})\b/);
      if (visMatch) return parseInt(visMatch[1], 10);
    }
    if (mData && mData.visibility_m !== undefined && mData.visibility_m !== null) {
      const n = Number(mData.visibility_m);
      if (!isNaN(n)) return n;
    }
    return 9999;
  }

  function decodeAviationTaf(rawTaf, targetDate) {
    if (!rawTaf || /\b(NIL|CNL)\b/i.test(rawTaf) || /AWAITING/i.test(rawTaf)) return null;
    const target = targetDate || new Date();
    const clean = rawTaf.trim().replace(/\s+/g, ' ');
    const tokens = [];
    clean.split(' ').forEach(function (tok) {
      const att = tok.match(/^(\d{4}\/\d{4})([-+A-Za-z].+)$/);
      if (att) {
        tokens.push(att[1], att[2]);
      } else {
        tokens.push(tok);
      }
    });

    let idx = 0;
    if (tokens[idx] && tokens[idx].toUpperCase() === 'TAF') idx++;
    while (tokens[idx] && (tokens[idx].toUpperCase() === 'AMD' || tokens[idx].toUpperCase() === 'COR')) idx++;
    const icao = tokens[idx++] || '';

    let issueZulu = '0000Z';
    let issueDay = target.getUTCDate();
    let anchorUtcMs = null;
    if (idx < tokens.length && /^\d{6}Z$/i.test(tokens[idx])) {
      issueDay = parseInt(tokens[idx].substring(0, 2), 10);
      const ih = parseInt(tokens[idx].substring(2, 4), 10);
      const im = parseInt(tokens[idx].substring(4, 6), 10);
      issueZulu = tokens[idx].substring(2, 6).toUpperCase() + 'Z';
      anchorUtcMs = resolveClosestDayUtc(issueDay, ih, im, target);
      idx++;
    }

    let validStr = '';
    let valStartDay = issueDay, valStartH = 0, valEndDay = issueDay, valEndH = 24;
    if (idx < tokens.length && /^(\d{2})(\d{2})\/(\d{2})(\d{2})$/.test(tokens[idx])) {
      const vm = tokens[idx].match(/^(\d{2})(\d{2})\/(\d{2})(\d{2})$/);
      valStartDay = parseInt(vm[1], 10);
      valStartH = parseInt(vm[2], 10);
      valEndDay = parseInt(vm[3], 10);
      valEndH = parseInt(vm[4], 10);
      validStr = tokens[idx++];
      if (anchorUtcMs === null) anchorUtcMs = resolveClosestDayUtc(valStartDay, valStartH, 0, target);
    }

    const groups = [];
    let curType = 'BASE';
    let curHeader = validStr;
    let curTokens = [];

    function pushCur() {
      if (curTokens.length || curType !== 'BASE') {
        groups.push({ type: curType, header: curHeader, tokens: curTokens });
      }
    }

    while (idx < tokens.length) {
      const t = tokens[idx];
      const tu = t.toUpperCase();
      if (/^FM\d{6}$/.test(tu)) {
        pushCur();
        curType = 'FM';
        curHeader = tu;
        curTokens = [];
        idx++;
        continue;
      }
      if (tu === 'BECMG' || tu === 'TEMPO') {
        pushCur();
        curType = tu;
        const nextT = tokens[idx + 1] || '';
        curHeader = /^\d{4}\/\d{4}$/.test(nextT) ? tu + ' ' + nextT : tu;
        idx += curHeader.includes(' ') ? 2 : 1;
        curTokens = [];
        continue;
      }
      if (tu === 'PROB30' || tu === 'PROB40') {
        pushCur();
        idx++;
        let hasTempo = false;
        if (idx < tokens.length && tokens[idx].toUpperCase() === 'TEMPO') {
          hasTempo = true;
          idx++;
        }
        let win = '';
        if (idx < tokens.length && /^\d{4}\/\d{4}$/.test(tokens[idx])) win = tokens[idx++];
        curType = hasTempo ? tu + '_TEMPO' : tu;
        curHeader = (tu + ' ' + (hasTempo ? 'TEMPO ' : '') + win).trim();
        curTokens = [];
        continue;
      }
      curTokens.push(t);
      idx++;
    }
    pushCur();

    const WX_RE = /^(?:(-|\+|VC)?(?:(?:MI|PR|BC|DR|BL|SH|TS|FZ)?(?:DZ|RA|SN|SG|IC|PL|GR|GS|UP|BR|FG|FU|VA|DU|SA|HZ|PY|SQ|PO|FC|SS|DS)+|(?:MI|PR|BC|DR|BL|SH|TS|FZ)))$/i;
    const RAIN_RE = /(-|\+|VC)?(TS|SH|FZ|BL)?(RA|DZ|GR|GS)|\b(VC)?TS\b|VCSH/i;

    function parseTokens(toks) {
      let windStr = 'VRB05KT', windDir = 'VRB', windSpd = 5, windGust = null;
      let visM = 9999, cavok = false;
      let rainPhenom = [], allWx = [], clouds = [];
      toks.forEach(function (tk) {
        const u = tk.toUpperCase();
        if (u === 'CAVOK') { cavok = true; visM = 9999; return; }
        const wMatch = u.match(/^(VRB|\d{3})(\d{2,3})(?:G(\d{2,3}))?KT$/);
        if (wMatch) {
          windDir = wMatch[1];
          windSpd = parseInt(wMatch[2], 10);
          windGust = wMatch[3] ? parseInt(wMatch[3], 10) : null;
          windStr = u;
          return;
        }
        if (/^\d{4}$/.test(u)) { visM = parseInt(u, 10); return; }
        const smMatch = u.match(/^(P)?(\d+)?(?:(\d+)\/(\d+))?SM$/);
        if (smMatch) {
          const whole = smMatch[2] ? parseInt(smMatch[2], 10) : 0;
          const num = smMatch[3] ? parseInt(smMatch[3], 10) : 0;
          const den = smMatch[4] ? parseInt(smMatch[4], 10) : 1;
          visM = Math.round((whole + (smMatch[3] ? num / den : 0)) * 1609.34);
          return;
        }
        if (/^(SKC|CLR|NSC|FEW|SCT|BKN|OVC|VV)\d{0,3}(CB|TCU)?$/.test(u)) { clouds.push(u); return; }
        if (u === 'NSW') { allWx = []; rainPhenom = []; return; }
        if (WX_RE.test(u)) {
          allWx.push(u);
          if (RAIN_RE.test(u)) rainPhenom.push(u);
        }
      });
      return { windStr, windDir, windSpd, windGust, visM, cavok, rainPhenom, allWx, clouds };
    }

    function parseWindow(hdr) {
      if (hdr.startsWith('FM')) {
        const fmM = hdr.match(/^FM(\d{2})(\d{2})(\d{2})$/);
        if (fmM) {
          const startMs = resolveTafDayUtc(parseInt(fmM[1], 10), parseInt(fmM[2], 10), parseInt(fmM[3], 10), anchorUtcMs, target);
          return { startMs: startMs, endMs: Infinity };
        }
      }
      const wM = hdr.match(/(\d{2})(\d{2})\/(\d{2})(\d{2})/);
      const sD = wM ? parseInt(wM[1], 10) : valStartDay;
      const sH = wM ? parseInt(wM[2], 10) : valStartH;
      const eD = wM ? parseInt(wM[3], 10) : valEndDay;
      const eH = wM ? parseInt(wM[4], 10) : valEndH;
      const startMs = resolveTafDayUtc(sD, sH, 0, anchorUtcMs, target);
      let endMs = resolveTafDayUtc(eD, eH, 0, anchorUtcMs, target);
      if (startMs !== null && endMs !== null && endMs < startMs) {
        endMs = resolveTafDayUtc(eD, eH, 0, startMs + 86400000, target);
      }
      return { startMs: startMs, endMs: endMs };
    }

    const targetMs = target.getTime();
    const parsedGroups = groups.map(function (g) {
      const win = parseWindow(g.header);
      const cond = parseTokens(g.tokens);
      return Object.assign({}, g, win, { cond: cond, rawText: (g.header + ' ' + g.tokens.join(' ')).trim() });
    });

    const baseGroup = parsedGroups.find(function (g) { return g.type === 'BASE'; }) || { cond: parseTokens([]) };
    let prevailing = Object.assign({}, baseGroup.cond);

    parsedGroups.forEach(function (g) {
      if (g.type === 'FM' && g.startMs !== null && g.startMs <= targetMs) {
        prevailing = Object.assign({}, g.cond);
      } else if (g.type === 'BECMG' && g.endMs !== null && g.endMs <= targetMs) {
        if (g.cond.windSpd > 0 || g.cond.windDir !== 'VRB') {
          prevailing.windStr = g.cond.windStr;
          prevailing.windDir = g.cond.windDir;
          prevailing.windSpd = g.cond.windSpd;
          prevailing.windGust = g.cond.windGust;
        }
        if (g.cond.visM !== 9999 || g.tokens.includes('9999') || g.cond.cavok) {
          prevailing.visM = g.cond.visM;
          prevailing.cavok = g.cond.cavok;
        }
        if (g.cond.allWx.length > 0 || g.tokens.includes('NSW')) {
          prevailing.allWx = g.cond.allWx.slice();
          prevailing.rainPhenom = g.cond.rainPhenom.slice();
        }
        if (g.cond.clouds.length > 0) prevailing.clouds = g.cond.clouds.slice();
      }
    });

    const activeFluctuations = [];
    let hasRain = prevailing.rainPhenom.length > 0;
    let activeRainPhenomena = prevailing.rainPhenom.slice();
    let minVisM = prevailing.visM;

    parsedGroups.forEach(function (g) {
      if (['TEMPO', 'PROB30', 'PROB40', 'PROB30_TEMPO', 'PROB40_TEMPO'].indexOf(g.type) >= 0) {
        if (g.startMs !== null && g.endMs !== null && g.startMs <= targetMs && targetMs < g.endMs) {
          activeFluctuations.push(g);
          if (g.cond.rainPhenom.length > 0) {
            hasRain = true;
            activeRainPhenomena.push.apply(activeRainPhenomena, g.cond.rainPhenom);
          }
          if (g.cond.visM < minVisM) minVisM = g.cond.visM;
        }
      }
    });

    return {
      icao: icao,
      issueZulu: issueZulu,
      validStr: validStr,
      prevailing: prevailing,
      activeFluctuations: activeFluctuations,
      hasRain: hasRain,
      activeRainPhenomena: Array.from(new Set(activeRainPhenomena)),
      hasReducedVis: minVisM < 5000,
      minVisM: minVisM,
      parsedGroups: parsedGroups
    };
  }

  function renderDecodedTafPanel(dec, els, fallbackText) {
    if (!els || !els.activeRow || !els.groupsList) return;
    if (!dec) {
      if (els.activeTag) {
        els.activeTag.textContent = els.offline ? 'Offline' : 'No Active TAF';
        els.activeTag.style.color = els.offline ? 'var(--red)' : 'var(--amber)';
      }
      els.activeRow.innerHTML = '<div style="color:var(--text-dim);">' + escapeHtml(fallbackText || 'No valid ICAO TAF available.') + '</div>';
      els.groupsList.innerHTML = '';
      return;
    }
    if (els.activeTag) {
      els.activeTag.textContent = els.cached ? 'Cached / Archive TAF' : 'Active Group Resolved';
      els.activeTag.style.color = els.cached ? 'var(--amber)' : 'var(--green)';
    }
    const prevWx = dec.prevailing.allWx && dec.prevailing.allWx.length ? dec.prevailing.allWx.join(' ') : 'NSW';
    const prevCld = dec.prevailing.clouds && dec.prevailing.clouds.length ? dec.prevailing.clouds.join(' ') : 'SKC';
    let flucHtml = '';
    if (dec.activeFluctuations && dec.activeFluctuations.length) {
      flucHtml = '<div style="margin-top:4px;">' + dec.activeFluctuations.map(function (g) {
        return '<span style="color:var(--amber);font-weight:700;">[ACTIVE ' + escapeHtml(g.type) + ': ' + escapeHtml(g.rawText) + ']</span>';
      }).join(' ') + '</div>';
    }
    els.activeRow.innerHTML =
      '<div><strong>Active Prevailing:</strong> ' + escapeHtml(dec.prevailing.windStr) +
      ' | Vis ' + escapeHtml(dec.prevailing.visM) + 'm | ' + escapeHtml(prevWx) + ' | ' + escapeHtml(prevCld) + '</div>' + flucHtml;

    if (dec.parsedGroups && dec.parsedGroups.length) {
      els.groupsList.innerHTML = dec.parsedGroups.map(function (g) {
        const isAct = dec.activeFluctuations && dec.activeFluctuations.some(function (af) { return af.rawText === g.rawText; });
        return '<div class="' + (isAct ? 'decoded-group-active' : '') + '">&#8227; ' + escapeHtml(g.rawText) + '</div>';
      }).join('');
    } else {
      els.groupsList.innerHTML = '';
    }
  }

  function computeRunwayVectorFromMetar(apt, rawMetar, backendVec, mData) {
    const vec = backendVec || {};
    const m = mData || {};
    const ends = (apt && apt.rwy_ends && apt.rwy_ends.length) ? apt.rwy_ends : [{ ident: String(Math.round(((apt && apt.rwy) || 210) / 10)), heading: (apt && apt.rwy) || 210 }];

    let wDir = vec.wind_dir !== undefined ? vec.wind_dir : m.wind_dir;
    let wSpd = vec.wind_spd_kt !== undefined ? vec.wind_spd_kt : m.wind_speed_kt;
    let wGust = vec.wind_gust_kt !== undefined ? vec.wind_gust_kt : m.wind_gust_kt;
    let varFrom = vec.wind_var_from !== undefined ? vec.wind_var_from : m.wind_var_from;
    let varTo = vec.wind_var_to !== undefined ? vec.wind_var_to : m.wind_var_to;

    if (rawMetar && !/\bNIL\b/i.test(rawMetar)) {
      const obsPart = rawMetar.split(/\b(?:NOSIG|BECMG|TEMPO|RMK)\b/i)[0];
      const wm = obsPart.match(/\b(VRB|\d{3})(\d{2,3})(?:G(\d{2,3}))?KT(?:\s+(\d{3})V(\d{3}))?\b/);
      if (wm) {
        wSpd = parseInt(wm[2], 10);
        wGust = wm[3] ? parseInt(wm[3], 10) : null;
        if (wSpd === 0 && wm[1] === '000') wDir = 'CALM';
        else if (wm[1] === 'VRB') wDir = 'VRB';
        else wDir = parseInt(wm[1], 10);
        if (wm[4] && wm[5]) {
          varFrom = parseInt(wm[4], 10);
          varTo = parseInt(wm[5], 10);
        }
      }
    }

    if (wDir === 0 && wSpd === 0) wDir = 'CALM';
    const isCalm = (wDir === 'CALM' || wSpd === 0);
    const isVrb = (wDir === 'VRB');

    let activeIdent = vec.active_runway_ident || vec.active_rwy;
    let rwyHdg = vec.active_runway_heading || vec.rwy_heading;
    if (!activeIdent || !rwyHdg) {
      if (!isCalm && !isVrb && wDir !== undefined) {
        let best = ends[0], bestHw = -999;
        ends.forEach(function (re) {
          const hw = Math.round(wSpd * Math.cos((Number(wDir) - re.heading) * Math.PI / 180) * 10) / 10;
          if (hw > bestHw) { bestHw = hw; best = re; }
        });
        activeIdent = best.ident;
        rwyHdg = best.heading;
      } else {
        activeIdent = ends[0].ident;
        rwyHdg = ends[0].heading;
      }
    }

    let hw = vec.headwind_kt;
    let xw = vec.crosswind_kt;
    let xwDir = vec.crosswind_dir;
    let gustHw = vec.gust_headwind_kt;
    let gustXw = vec.gust_crosswind_kt;
    let maxVarXw = vec.max_crosswind_kt;

    if (isCalm) {
      hw = 0; xw = 0; xwDir = 'CALM';
    } else if (isVrb) {
      hw = 0;
      xw = wSpd || 0;
      xwDir = 'VRB';
      if (wGust) gustXw = wGust;
      maxVarXw = wGust || wSpd || 0;
    } else if (wDir !== undefined && wSpd !== undefined) {
      const rad = (Number(wDir) - rwyHdg) * Math.PI / 180;
      if (hw === undefined) hw = Math.round(wSpd * Math.cos(rad) * 10) / 10;
      const rawXw = Math.round(wSpd * Math.sin(rad) * 10) / 10;
      if (xw === undefined) xw = Math.abs(rawXw);
      if (!xwDir) xwDir = rawXw > 0 ? 'RIGHT' : (rawXw < 0 ? 'LEFT' : 'HEAD');
      if (wGust && gustHw === undefined) gustHw = Math.round(wGust * Math.cos(rad) * 10) / 10;
      if (wGust && gustXw === undefined) gustXw = Math.round(Math.abs(wGust * Math.sin(rad)) * 10) / 10;
      if (varFrom !== undefined && varTo !== undefined && varFrom !== null && varTo !== null && maxVarXw === undefined) {
        let worst = xw;
        const span = (varTo - varFrom + 360) % 360;
        for (let step = 0; step <= span; step += 5) {
          const d = (varFrom + step) % 360;
          const cand = Math.abs((wGust || wSpd) * Math.sin((d - rwyHdg) * Math.PI / 180));
          if (cand > worst) worst = Math.round(cand * 10) / 10;
        }
        maxVarXw = worst;
      }
    }

    return {
      active_runway_ident: activeIdent,
      active_runway_heading: rwyHdg,
      wind_dir: wDir,
      wind_spd_kt: wSpd,
      wind_gust_kt: wGust,
      wind_var_from: varFrom,
      wind_var_to: varTo,
      headwind_kt: hw,
      crosswind_kt: xw,
      crosswind_dir: xwDir,
      gust_headwind_kt: gustHw,
      gust_crosswind_kt: gustXw,
      max_crosswind_kt: maxVarXw,
      is_calm: isCalm,
      is_vrb: isVrb
    };
  }

  function formatWindVectorSummary(v) {
    if (!v || v.wind_spd_kt === undefined || v.wind_spd_kt === null) {
      return 'RWY ' + ((v && v.active_runway_ident) || '--') + ' | Wind --';
    }
    const rwy = 'RWY ' + (v.active_runway_ident || '--');
    if (v.is_calm) return rwy + ' | CALM (0KT)';
    const gustStr = v.wind_gust_kt ? 'G' + v.wind_gust_kt : '';
    if (v.is_vrb) {
      return rwy + ' | VRB ' + v.wind_spd_kt + gustStr + 'KT (Max XW ' + (v.max_crosswind_kt || v.wind_spd_kt) + 'KT)';
    }
    const dPad = String(v.wind_dir).padStart(3, '0') + '°';
    let tail = 'HW ' + v.headwind_kt + ' · XW ' + v.crosswind_kt + 'KT ' + (v.crosswind_dir || '');
    if (v.gust_crosswind_kt !== undefined && v.gust_crosswind_kt !== null) {
      tail += ' (Gust XW ' + v.gust_crosswind_kt + 'KT)';
    } else if (v.max_crosswind_kt && v.max_crosswind_kt > v.crosswind_kt) {
      tail += ' (Var max XW ' + v.max_crosswind_kt + 'KT)';
    }
    return rwy + ' | ' + dPad + '/' + v.wind_spd_kt + gustStr + 'KT (' + tail + ')';
  }

  function getDynamicSoundingRating(cape, cin) {
    let capeLabel = 'Unavailable';
    let capeColor = 'var(--text-dim)';
    if (cape !== null && cape !== undefined && !isNaN(Number(cape))) {
      const c = Number(cape);
      if (c >= 2000) { capeLabel = 'J/kg (Strong)'; capeColor = 'var(--red)'; }
      else if (c >= 1000) { capeLabel = 'J/kg (Moderate)'; capeColor = 'var(--amber)'; }
      else if (c >= 300) { capeLabel = 'J/kg (Marginal)'; capeColor = 'var(--sky)'; }
      else { capeLabel = 'J/kg (Weak)'; capeColor = 'var(--green)'; }
    }
    let cinLabel = 'Unavailable';
    let cinColor = 'var(--text-dim)';
    if (cin !== null && cin !== undefined && !isNaN(Number(cin))) {
      const k = Math.abs(Number(cin));
      if (k <= 25) { cinLabel = 'J/kg (Weak Cap)'; cinColor = 'var(--green)'; }
      else if (k <= 75) { cinLabel = 'J/kg (Mod Cap)'; cinColor = 'var(--amber)'; }
      else { cinLabel = 'J/kg (Strong Cap)'; cinColor = 'var(--sky)'; }
    }
    return { capeLabel: capeLabel, capeColor: capeColor, cinLabel: cinLabel, cinColor: cinColor };
  }

  async function hydrateAirportsFromApi(endpoint, opts) {
    const o = opts || {};
    const url = endpoint || '/api/airports';
    const aliasMap = o.aliases || ALIASES;
    const defaultRadarName = o.defaultRadarName || 'TMD Radar Network';
    const defaultRadarUrl = o.defaultRadarUrl || 'https://weather.tmd.go.th/THA_loop.php';
    const resp = await fetch(apiUrl(url));
    if (!resp.ok) throw new Error('HTTP ' + resp.status);
    const list = await resp.json();
    const map = {};
    list.forEach(function (a) {
      map[a.icao] = Object.assign({}, a, {
        radarName: a.radar_name || a.radar || defaultRadarName,
        radarUrl: a.radar_url || defaultRadarUrl,
        actualTaf: '',
        latestMetar: '',
        latestMetarData: null,
        decodedTaf: null,
        modelSounding: null,
        tafIsLive: false,
        metarIsLive: false,
        tafSource: '',
        metarSource: ''
      });
    });
    Object.keys(aliasMap).forEach(function (alias) {
      if (map[aliasMap[alias]]) map[alias] = map[aliasMap[alias]];
    });
    return { list: list, map: map };
  }

  function populateAirportSelect(selectEl, list, selectedIcao, opts) {
    if (!selectEl || !Array.isArray(list) || !list.length) return;
    const o = opts || {};
    const defaultRegion = o.defaultRegion || 'Thailand Airports';
    const grouped = new Map();
    list.forEach(function (a) {
      const reg = a.region || REGION_BY_ICAO[a.icao] || defaultRegion;
      if (!grouped.has(reg)) grouped.set(reg, []);
      grouped.get(reg).push(a);
    });
    selectEl.innerHTML = '';
    grouped.forEach(function (items, label) {
      const og = document.createElement('optgroup');
      og.label = label;
      items.forEach(function (a) {
        const opt = document.createElement('option');
        opt.value = a.icao;
        const aliasSuffix = (o.showAliases && Array.isArray(a.aliases) && a.aliases.length)
          ? ' [' + a.aliases.join(', ') + ']'
          : '';
        opt.textContent = a.icao + ' | ' + a.name + aliasSuffix;
        if (a.icao === selectedIcao) opt.selected = true;
        og.appendChild(opt);
      });
      selectEl.appendChild(og);
    });
  }

  global.AeroCastShared = {
    API_BASE: API_BASE,
    apiUrl: apiUrl,
    SVGS: SVGS,
    QUICK_BASES: QUICK_BASES,
    INTL_QUICK_BASES: INTL_QUICK_BASES,
    ALIASES: ALIASES,
    INTL_ALIASES: INTL_ALIASES,
    normalizeIntlIcao: normalizeIntlIcao,
    pad2: pad2,
    escapeHtml: escapeHtml,
    formatRelativeAge: formatRelativeAge,
    getFormattedTimes: getFormattedTimes,
    getActiveTafCycleInfo: getActiveTafCycleInfo,
    isOperationalWindow: isOperationalWindow,
    resolveClosestDayUtc: resolveClosestDayUtc,
    resolveTafDayUtc: resolveTafDayUtc,
    parseObsAgeHours: parseObsAgeHours,
    parseMetarVisibility: parseMetarVisibility,
    decodeAviationTaf: decodeAviationTaf,
    renderDecodedTafPanel: renderDecodedTafPanel,
    computeRunwayVectorFromMetar: computeRunwayVectorFromMetar,
    formatWindVectorSummary: formatWindVectorSummary,
    getDynamicSoundingRating: getDynamicSoundingRating,
    hydrateAirportsFromApi: hydrateAirportsFromApi,
    populateAirportSelect: populateAirportSelect
  };
})(window);
