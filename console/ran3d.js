/* Night Shift Handover — Zero-dependency Interactive 3D Telecom RAN Digital Twin
   Three data-driven 3D models bound to live/pipeline NOC-8239 telemetry:
     1. clusters : 3D Hexagonal Cluster Topology (160 towers x 3 sectors + backhaul arcs)
     2. mast     : 3D Macro Cell Tower Inspector (lattice mast + 3x 120deg RF cones)
     3. skyline  : 3D 48h Traffic x Vendor x Fault Skyline + live scrubber laser plane */
'use strict';

(function () {
  const NSRan3D = {};
  const st = {
    doc: null,
    iv: 0,
    mode: 'clusters',      // clusters | mast | skyline
    metric: 'outages',     // outages | live | trust | sleeping
    focusSite: null,
    yaw: -0.62,
    pitch: 0.56,
    zoom: 1.0,
    autoOrbit: true,
    dragging: false,
    dragMoved: false,
    lastX: 0,
    lastY: 0,
    mouseX: -1,
    mouseY: -1,
    hover: null,
    hits: [],
    t: 0,
    visible: true,
    raf: 0,
    lastFrame: 0,
    wired: false,
    cache: null,
  };

  const $id = (id) => document.getElementById(id);
  const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
  const isLight = () => document.documentElement.dataset.theme === 'light';
  const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
  const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  function hexToRgba(color, a = 1) {
    const c = String(color || '#338ced').trim();
    if (c.startsWith('rgb')) {
      const m = c.match(/[\d.]+/g);
      if (m && m.length >= 3) return `rgba(${m[0]},${m[1]},${m[2]},${a})`;
    }
    let h = c.replace('#', '');
    if (h.length === 3) h = h.split('').map((x) => x + x).join('');
    if (h.length !== 6) return `rgba(51,140,237,${a})`;
    const n = parseInt(h, 16);
    return `rgba(${(n >> 16) & 255},${(n >> 8) & 255},${n & 255},${a})`;
  }

  function statusColor(ch) {
    if (ch === 'I') return css('--critical') || '#dc3c3d';
    if (ch === 'S') return css('--sleep') || '#9887ef';
    if (ch === 'M') return css('--warning') || '#fbb315';
    if (ch === 'd') return css('--serious') || '#f18a59';
    if (ch === 'X') return css('--st-decom') || '#333333';
    if (ch === '.') return css('--st-missing') || '#555555';
    if (ch === 'p') return css('--st-partial') || '#4f8a39';
    return css('--charlie') || '#00a888';
  }

  function vendorColor(v) {
    if (v === 'ALPHA') return css('--alpha') || '#338ced';
    if (v === 'BRAVO') return css('--bravo') || '#e76624';
    if (v === 'CHARLIE') return css('--charlie') || '#00a888';
    return css('--sleep') || '#9887ef';
  }

  function buildCache(doc) {
    if (!doc || !doc.cells || !doc.cells.length) return null;
    const rowsByCell = {};
    doc.timeline.cells.forEach((cid, idx) => { rowsByCell[cid] = doc.timeline.rows[idx] || ''; });

    const trustByCell = {};
    (doc.quality?.cell_profiles?.cells || []).forEach((cp) => { trustByCell[cp.cell_id] = cp; });

    const sleepByCell = {};
    (doc.sleeping || []).forEach((sl) => { sleepByCell[sl.cell_id] = sl; });

    const incBySite = {};
    (doc.incidents || []).forEach((inc) => { (incBySite[inc.site_id] = incBySite[inc.site_id] || []).push(inc); });

    const siteMap = {};
    doc.cells.forEach((c) => {
      let s = siteMap[c.site_id];
      if (!s) {
        s = {
          site_id: c.site_id,
          cluster: c.cluster || 'CORE',
          vendor: c.vendor || 'ALPHA',
          cells: [],
          incidents: incBySite[c.site_id] || [],
          unplannedCount: 0,
          plannedCount: 0,
          maxSev: 'OK',
          unplannedMin: 0,
          shortfallGb: 0,
          sleepingCells: [],
          minTrust: 100,
          bandMhz: c.band_mhz || 1800,
        };
        siteMap[c.site_id] = s;
      }
      const cp = trustByCell[c.cell_id];
      if (cp && typeof cp.quality_score === 'number') s.minTrust = Math.min(s.minTrust, cp.quality_score);
      if (sleepByCell[c.cell_id]) s.sleepingCells.push(sleepByCell[c.cell_id]);
      s.cells.push({
        ...c,
        row: rowsByCell[c.cell_id] || '',
        trust: cp || null,
        sleep: sleepByCell[c.cell_id] || null,
      });
    });

    const sevRank = { P1: 4, P2: 3, P3: 2, P4: 1, OK: 0 };
    const sites = Object.values(siteMap).sort((a, b) => a.cluster.localeCompare(b.cluster) || a.site_id.localeCompare(b.site_id));
    sites.forEach((s) => {
      s.cells.sort((a, b) => a.cell_id.localeCompare(b.cell_id));
      s.incidents.forEach((inc) => {
        if (inc.planned) s.plannedCount += 1;
        else {
          s.unplannedCount += 1;
          s.unplannedMin += inc.duration_min || 0;
          s.shortfallGb += inc.est_traffic_lost_gb || 0;
          const sv = inc.severity || 'P4';
          if ((sevRank[sv] || 0) > (sevRank[s.maxSev] || 0)) s.maxSev = sv;
        }
      });
    });

    // Arrange sites onto clustered hexagonal islands in the XZ plane
    const clusters = {};
    sites.forEach((s) => { (clusters[s.cluster] = clusters[s.cluster] || []).push(s); });
    const clusterNames = Object.keys(clusters).sort();
    const clCenters = [];
    const nCl = clusterNames.length;
    const clRingR = nCl <= 1 ? 0 : (nCl <= 4 ? 148 : 192);
    clusterNames.forEach((cl, ci) => {
      const ang = nCl <= 1 ? 0 : (ci / nCl) * Math.PI * 2 - Math.PI / 2;
      const cx = Math.cos(ang) * clRingR;
      const cz = Math.sin(ang) * clRingR;
      clCenters.push({ name: cl, x: cx, z: cz, count: clusters[cl].length });

      const list = clusters[cl];
      const cols = Math.ceil(Math.sqrt(list.length * 1.15));
      const spacing = nCl <= 2 ? 42 : 31;
      const rows = Math.ceil(list.length / cols);
      list.forEach((s, idx) => {
        const r = Math.floor(idx / cols);
        const col = idx % cols;
        const hexOff = (r % 2) * (spacing * 0.5);
        s.x = cx + (col - (cols - 1) / 2) * spacing + hexOff;
        s.z = cz + (r - (rows - 1) / 2) * (spacing * 0.866);
      });
    });

    // Pick problem sites for backhaul arcs + hero mast default
    const problemSites = sites.filter((s) => s.unplannedCount > 0 || s.sleepingCells.length > 0);
    const topP1 = sites.slice().sort((a, b) => (sevRank[b.maxSev] - sevRank[a.maxSev]) || (b.shortfallGb - a.shortfallGb))[0] || sites[0];
    const topSleep = sites.find((s) => s.sleepingCells.length > 0) || topP1;

    // Build hourly 3D skyline buckets (up to 48 hours x vendors)
    const ivPerHour = Math.max(1, Math.round(60 / (doc.window.interval_min || 5)));
    const nIv = doc.window.intervals || 576;
    const nHours = Math.ceil(nIv / ivPerHour);
    const vendors = Object.keys(doc.traffic_gb_per_interval || {}).sort();
    const skyline = [];
    let maxHourGb = 1;
    for (let h = 0; h < nHours; h++) {
      const i0 = h * ivPerHour;
      const i1 = Math.min(nIv, i0 + ivPerHour);
      const row = { hour: h, i0, i1, byVendor: {}, unplanned: 0, planned: 0, sleeping: 0 };
      vendors.forEach((v) => {
        const tg = doc.traffic_gb_per_interval[v] || [];
        const prb = doc.prb_pct_per_interval?.[v] || [];
        let gb = 0, pSum = 0, pCnt = 0;
        for (let i = i0; i < i1; i++) {
          if (tg[i] != null) gb += tg[i];
          if (prb[i] != null) { pSum += prb[i]; pCnt += 1; }
        }
        maxHourGb = Math.max(maxHourGb, gb);
        row.byVendor[v] = { gb, prb: pCnt ? pSum / pCnt : 0 };
      });
      (doc.incidents || []).forEach((inc) => {
        if (inc.end_iv >= i0 && inc.start_iv < i1) {
          if (inc.planned) row.planned += 1; else row.unplanned += 1;
        }
      });
      (doc.sleeping || []).forEach((sl) => {
        if (sl.end_iv >= i0 && sl.start_iv < i1) row.sleeping += 1;
      });
      skyline.push(row);
    }

    return {
      sites,
      siteMap,
      clusters: clCenters,
      problemSites,
      topP1,
      topSleep,
      vendors,
      skyline,
      maxHourGb,
      ivPerHour,
      nHours,
    };
  }

  /* ---------- 3D Math ---------- */
  function project(x, y, z, w, h) {
    const cy = Math.cos(st.yaw), sy = Math.sin(st.yaw);
    const cp = Math.cos(st.pitch), sp = Math.sin(st.pitch);
    const x1 = x * cy - z * sy;
    const z1 = x * sy + z * cy;
    const y2 = y * cp - z1 * sp;
    const z2 = y * sp + z1 * cp;
    const camDist = 660 / st.zoom;
    const denom = camDist + z2;
    if (denom < 30) return null;
    const scale = 560 / denom;
    return {
      x: w * 0.5 + x1 * scale,
      y: h * 0.56 - y2 * scale,
      z: z2,
      scale,
    };
  }

  function hexPoints(cx, cz, r, y) {
    const pts = [];
    for (let k = 0; k < 6; k++) {
      const a = (k * Math.PI) / 3 + Math.PI / 6;
      pts.push([cx + Math.cos(a) * r, y, cz + Math.sin(a) * r]);
    }
    return pts;
  }

  function drawPoly(ctx, pts2d, fill, stroke, lw = 1) {
    if (!pts2d || pts2d.some((p) => !p)) return;
    ctx.beginPath();
    ctx.moveTo(pts2d[0].x, pts2d[0].y);
    for (let i = 1; i < pts2d.length; i++) ctx.lineTo(pts2d[i].x, pts2d[i].y);
    ctx.closePath();
    if (fill) { ctx.fillStyle = fill; ctx.fill(); }
    if (stroke) { ctx.strokeStyle = stroke; ctx.lineWidth = lw; ctx.stroke(); }
  }

  /* ---------- Mode 1: 3D Hex Cluster Topology (160 Sites) ---------- */
  function renderClusters3D(ctx, w, h) {
    const cache = st.cache;
    const iv = st.iv;
    const light = isLight();
    const gridCol = light ? 'rgba(30,45,70,0.09)' : 'rgba(130,170,235,0.09)';
    const ringCol = light ? 'rgba(37,125,224,0.18)' : 'rgba(51,140,237,0.22)';

    // Ground RF grid rings & axes
    for (let r = 90; r <= 330; r += 80) {
      ctx.beginPath();
      let started = false;
      for (let k = 0; k <= 48; k++) {
        const a = (k / 48) * Math.PI * 2;
        const p = project(Math.cos(a) * r, 0, Math.sin(a) * r, w, h);
        if (!p) continue;
        if (!started) { ctx.moveTo(p.x, p.y); started = true; } else ctx.lineTo(p.x, p.y);
      }
      ctx.strokeStyle = r === 250 ? ringCol : gridCol;
      ctx.lineWidth = 1;
      ctx.stroke();
    }

    // Backhaul arcs from Core Center [0, 72, 0] to anomaly/active sites
    const core = project(0, 76, 0, w, h);
    const drawList = [];

    // Core Aggregation Node
    if (core) {
      drawList.push({
        z: core.z - 80,
        fn: () => {
          const base = project(0, 0, 0, w, h);
          if (base) {
            ctx.strokeStyle = hexToRgba(css('--charlie'), 0.45);
            ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.moveTo(base.x, base.y); ctx.lineTo(core.x, core.y); ctx.stroke();
          }
          const pulse = 7 + Math.sin(st.t * 3) * 2.5;
          ctx.fillStyle = hexToRgba(css('--charlie'), 0.25);
          ctx.beginPath(); ctx.arc(core.x, core.y, pulse * 1.9, 0, Math.PI * 2); ctx.fill();
          ctx.fillStyle = css('--charlie');
          ctx.beginPath(); ctx.arc(core.x, core.y, 4.5, 0, Math.PI * 2); ctx.fill();
          ctx.font = '600 10px "JetBrains Mono", monospace';
          ctx.fillStyle = css('--ink');
          ctx.textAlign = 'center';
          ctx.fillText('5G/LTE CORE NOC-8239', core.x, core.y - 12);
        },
      });
    }

    // Animated X2/S1 microwave arcs to priority anomaly sites
    const arcTargets = cache.problemSites.slice(0, 14);
    arcTargets.forEach((s, idx) => {
      const midP = project(s.x * 0.5, 92, s.z * 0.5, w, h);
      const endP = project(s.x, 18, s.z, w, h);
      if (!core || !midP || !endP) return;
      const col = s.unplannedCount > 0 ? css('--critical') : css('--sleep');
      drawList.push({
        z: (core.z + endP.z) * 0.5,
        fn: () => {
          ctx.strokeStyle = hexToRgba(col, 0.28);
          ctx.lineWidth = 1.2;
          ctx.beginPath();
          ctx.moveTo(core.x, core.y);
          ctx.quadraticCurveTo(midP.x, midP.y, endP.x, endP.y);
          ctx.stroke();
          // Travelling signal packet
          const u = (st.t * 0.55 + idx * 0.19) % 1;
          const qx = (1 - u) * (1 - u) * core.x + 2 * (1 - u) * u * midP.x + u * u * endP.x;
          const qy = (1 - u) * (1 - u) * core.y + 2 * (1 - u) * u * midP.y + u * u * endP.y;
          ctx.fillStyle = col;
          ctx.beginPath(); ctx.arc(qx, qy, 2.4, 0, Math.PI * 2); ctx.fill();
        },
      });
    });

    // Cluster floating labels
    cache.clusters.forEach((cl) => {
      const lp = project(cl.x, 8, cl.z, w, h);
      if (!lp) return;
      drawList.push({
        z: lp.z + 200,
        fn: () => {
          ctx.font = '600 10.5px "JetBrains Mono", monospace';
          ctx.fillStyle = hexToRgba(css('--ink-2'), 0.85);
          ctx.textAlign = 'center';
          ctx.fillText(`${cl.name} (${cl.count})`, lp.x, lp.y + 18);
        },
      });
    });

    // 160 Sites as 3D extruded telecom pylons + 3-sector heads
    st.hits = [];
    cache.sites.forEach((s) => {
      const chs = s.cells.map((c) => c.row[iv] || '.');
      const hasI = chs.includes('I');
      const hasS = chs.includes('S');
      const hasM = chs.includes('M');
      const hasLiveProb = hasI || hasS || hasM || chs.includes('d');

      let hVal = 14;
      let col = vendorColor(s.vendor);
      let badge = '';

      if (st.metric === 'live') {
        hVal = hasI ? 76 : hasS ? 64 : hasM ? 48 : chs.includes('d') ? 38 : 16;
        col = hasI ? css('--critical') : hasS ? css('--sleep') : hasM ? css('--warning') : hasLiveProb ? css('--serious') : vendorColor(s.vendor);
        if (hasI) badge = 'DOWN';
        else if (hasS) badge = 'SLEEP';
      } else if (st.metric === 'trust') {
        const deficit = Math.max(0, 100 - s.minTrust);
        hVal = 12 + deficit * 2.1;
        col = s.minTrust < 90 ? css('--critical') : s.minTrust < 95 ? css('--warning') : css('--charlie');
        if (s.minTrust < 92) badge = `${s.minTrust.toFixed(0)}`;
      } else if (st.metric === 'sleeping') {
        hVal = s.sleepingCells.length ? 86 : s.unplannedCount ? 26 : 12;
        col = s.sleepingCells.length ? css('--sleep') : s.unplannedCount ? hexToRgba(css('--critical'), 0.65) : vendorColor(s.vendor);
        if (s.sleepingCells.length) badge = `☾ ${s.sleepingCells[0].cell_id}`;
      } else {
        // default 'outages': cumulative incident impact + live highlight
        hVal = s.unplannedCount ? clamp(36 + s.unplannedMin * 0.35 + s.shortfallGb * 0.4, 34, 112)
          : s.sleepingCells.length ? 68
          : s.plannedCount ? 28
          : 12;
        col = s.unplannedCount ? css('--critical') : s.sleepingCells.length ? css('--sleep') : s.plannedCount ? css('--warning') : vendorColor(s.vendor);
        if (s.maxSev === 'P1') badge = `P1 ${s.site_id}`;
        else if (s.sleepingCells.length) badge = `☾ ${s.site_id}`;
      }

      const baseP = project(s.x, 0, s.z, w, h);
      const topP = project(s.x, hVal, s.z, w, h);
      if (!baseP || !topP) return;

      const hovered = st.hover && st.hover.site_id === s.site_id;
      const focused = st.focusSite === s.site_id;
      const hexR = hovered || focused ? 13.5 : 10.5;
      const hexBase = hexPoints(s.x, s.z, hexR, 0).map((pt) => project(pt[0], pt[1], pt[2], w, h));

      drawList.push({
        z: baseP.z,
        fn: () => {
          // 1. Hexagonal plinth on terrain
          const alphaFill = hovered || focused ? 0.45 : (hasLiveProb || s.unplannedCount || s.sleepingCells.length ? 0.28 : 0.14);
          drawPoly(ctx, hexBase, hexToRgba(col, alphaFill), hexToRgba(col, hovered || focused ? 0.95 : 0.52), hovered || focused ? 1.8 : 1);

          // 2. 3D Tower Pylon shaft + glow halo
          const width = Math.max(2.4, 4.8 * baseP.scale);
          ctx.lineCap = 'round';
          if (s.unplannedCount || s.sleepingCells.length || hasLiveProb || hovered) {
            ctx.strokeStyle = hexToRgba(col, 0.25);
            ctx.lineWidth = width * 2.5;
            ctx.beginPath(); ctx.moveTo(baseP.x, baseP.y); ctx.lineTo(topP.x, topP.y); ctx.stroke();
          }
          ctx.strokeStyle = col;
          ctx.lineWidth = width;
          ctx.beginPath(); ctx.moveTo(baseP.x, baseP.y); ctx.lineTo(topP.x, topP.y); ctx.stroke();

          // 3. 3 Sector RF Lobe Crown at mast tip (0°, 120°, 240°)
          for (let sec = 0; sec < 3; sec++) {
            const ang = (sec * 2 * Math.PI) / 3 - Math.PI / 2;
            const lobeR = 9.5;
            const pEnd = project(s.x + Math.cos(ang) * lobeR, hVal + 1.5, s.z + Math.sin(ang) * lobeR, w, h);
            if (!pEnd) continue;
            const ch = chs[sec] || 'U';
            ctx.strokeStyle = statusColor(ch);
            ctx.lineWidth = Math.max(1.8, 2.6 * topP.scale);
            ctx.beginPath(); ctx.moveTo(topP.x, topP.y); ctx.lineTo(pEnd.x, pEnd.y); ctx.stroke();
          }

          // 4. Pulsing RF beacon on P1 / sleeping / active fault
          if (hasI || hasS || s.maxSev === 'P1' || s.sleepingCells.length || hovered) {
            // JS % keeps the sign: towers left of centre (s.x < 0) would get a negative
            // wave and a negative arc radius (IndexSizeError). Wrap into [0, 1).
            const wave = (((st.t * 1.4 + s.x * 0.03) % 1) + 1) % 1;
            const rPulse = (4 + wave * 12) * topP.scale;
            ctx.strokeStyle = hexToRgba(col, (1 - wave) * 0.9);
            ctx.lineWidth = 1.4;
            ctx.beginPath(); ctx.arc(topP.x, topP.y, rPulse, 0, Math.PI * 2); ctx.stroke();
          }

          // 5. Floating Diamond Head
          ctx.fillStyle = hovered ? '#ffffff' : col;
          ctx.beginPath();
          ctx.moveTo(topP.x, topP.y - 4.5);
          ctx.lineTo(topP.x + 4, topP.y);
          ctx.lineTo(topP.x, topP.y + 4.5);
          ctx.lineTo(topP.x - 4, topP.y);
          ctx.closePath();
          ctx.fill();

          if (badge || hovered || focused) {
            ctx.font = '600 10px "JetBrains Mono", monospace';
            ctx.textAlign = 'center';
            const lbl = hovered ? `${s.site_id} (${s.vendor})` : (badge || s.site_id);
            ctx.fillStyle = light ? 'rgba(255,255,255,0.85)' : 'rgba(11,11,11,0.78)';
            const tw = ctx.measureText(lbl).width + 8;
            ctx.fillRect(topP.x - tw / 2, topP.y - 20, tw, 13);
            ctx.fillStyle = hovered ? css('--ink') : col;
            ctx.fillText(lbl, topP.x, topP.y - 10);
          }

          st.hits.push({
            kind: 'site',
            site: s,
            x: topP.x,
            y: (topP.y + baseP.y) * 0.5,
            r: Math.max(12, Math.abs(baseP.y - topP.y) * 0.5 + 8),
            topX: topP.x,
            topY: topP.y,
          });
        },
      });
    });

    drawList.sort((a, b) => b.z - a.z).forEach((d) => d.fn());
  }

  /* ---------- Mode 2: 3D Macro Cell Tower Inspector (Single Site 3-Sector) ---------- */
  function renderMast3D(ctx, w, h) {
    const cache = st.cache;
    const site = cache.siteMap[st.focusSite] || cache.topP1 || cache.sites[0];
    if (!site) return;
    st.focusSite = site.site_id;
    const iv = st.iv;
    const light = isLight();
    const drawList = [];

    // Ground Azimuth Compass Rings (0°, 120°, 240°)
    for (let r = 65; r <= 195; r += 65) {
      ctx.beginPath();
      let started = false;
      for (let k = 0; k <= 64; k++) {
        const a = (k / 64) * Math.PI * 2;
        const p = project(Math.cos(a) * r, 0, Math.sin(a) * r, w, h);
        if (!p) continue;
        if (!started) { ctx.moveTo(p.x, p.y); started = true; } else ctx.lineTo(p.x, p.y);
      }
      ctx.strokeStyle = hexToRgba(css('--axis'), r === 195 ? 0.5 : 0.25);
      ctx.lineWidth = 1;
      ctx.stroke();
    }

    // Concrete Foundation Pad + Shelter Box
    const pad = hexPoints(0, 0, 32, 0).map((p) => project(p[0], p[1], p[2], w, h));
    drawPoly(ctx, pad, hexToRgba(css('--surface-3'), 0.85), css('--axis'), 1.2);

    // Tapered 3-legged Lattice Tower Mast (y: 0 -> 175)
    const legs = 3;
    const levels = 7;
    const towerR0 = 20, towerR1 = 6.5, towerH = 178;
    const node = (lvl, leg) => {
      const f = lvl / levels;
      const r = towerR0 + (towerR1 - towerR0) * f;
      const ang = (leg * 2 * Math.PI) / legs + Math.PI / 6;
      return project(Math.cos(ang) * r, f * towerH, Math.sin(ang) * r, w, h);
    };

    for (let lvl = 0; lvl < levels; lvl++) {
      for (let leg = 0; leg < legs; leg++) {
        const n1 = node(lvl, leg);
        const n2 = node(lvl + 1, leg);
        const n3 = node(lvl, (leg + 1) % legs);
        const n4 = node(lvl + 1, (leg + 1) % legs);
        if (!n1 || !n2 || !n3 || !n4) continue;
        const zMid = (n1.z + n2.z + n3.z + n4.z) * 0.25;
        drawList.push({
          z: zMid,
          fn: () => {
            ctx.strokeStyle = light ? '#4a5568' : '#94a3b8';
            ctx.lineWidth = 1.9;
            ctx.beginPath(); ctx.moveTo(n1.x, n1.y); ctx.lineTo(n2.x, n2.y); ctx.stroke();
            ctx.strokeStyle = light ? 'rgba(74,85,104,0.55)' : 'rgba(148,163,184,0.45)';
            ctx.lineWidth = 1.1;
            ctx.beginPath();
            ctx.moveTo(n1.x, n1.y); ctx.lineTo(n3.x, n3.y);
            ctx.moveTo(n1.x, n1.y); ctx.lineTo(n4.x, n4.y);
            ctx.stroke();
          },
        });
      }
    }

    // Aviation Beacon Tip
    const spireBase = project(0, towerH, 0, w, h);
    const spireTip = project(0, towerH + 26, 0, w, h);
    if (spireBase && spireTip) {
      drawList.push({
        z: spireTip.z - 20,
        fn: () => {
          ctx.strokeStyle = css('--ink-2'); ctx.lineWidth = 2;
          ctx.beginPath(); ctx.moveTo(spireBase.x, spireBase.y); ctx.lineTo(spireTip.x, spireTip.y); ctx.stroke();
          const blink = 0.45 + 0.55 * Math.sin(st.t * 4.5);
          ctx.fillStyle = hexToRgba(css('--critical'), blink * 0.35);
          ctx.beginPath(); ctx.arc(spireTip.x, spireTip.y, 11, 0, Math.PI * 2); ctx.fill();
          ctx.fillStyle = css('--critical');
          ctx.beginPath(); ctx.arc(spireTip.x, spireTip.y, 3.6, 0, Math.PI * 2); ctx.fill();
        },
      });
    }

    // 3 Sector Panels + Volumetric 3D RF Radiation Cones (0°, 120°, 240°)
    st.hits = [];
    site.cells.slice(0, 3).forEach((cell, idx) => {
      const ang = (idx * 2 * Math.PI) / 3 - Math.PI / 2;
      const spread = 0.42;
      const ch = cell.row[iv] || 'U';
      const isSleep = !!cell.sleep || ch === 'S';
      const isDown = ch === 'I' || ch === 'M' || ch === 'd';
      const col = isDown ? statusColor(ch) : isSleep ? css('--sleep') : vendorColor(cell.vendor);

      const panelPos = [Math.cos(ang) * 14, towerH - 16, Math.sin(ang) * 14];
      const panelP = project(panelPos[0], panelPos[1], panelPos[2], w, h);
      const beamLen = isDown ? 92 : isSleep ? 132 : 168;
      const farLeft = project(Math.cos(ang - spread) * beamLen, panelPos[1] - 48, Math.sin(ang - spread) * beamLen, w, h);
      const farRight = project(Math.cos(ang + spread) * beamLen, panelPos[1] - 48, Math.sin(ang + spread) * beamLen, w, h);
      const farGroundL = project(Math.cos(ang - spread) * beamLen, 2, Math.sin(ang - spread) * beamLen, w, h);
      const farGroundR = project(Math.cos(ang + spread) * beamLen, 2, Math.sin(ang + spread) * beamLen, w, h);
      const midP = project(Math.cos(ang) * (beamLen * 0.62), panelPos[1] * 0.55, Math.sin(ang) * (beamLen * 0.62), w, h);

      if (!panelP || !farLeft || !farRight || !farGroundL || !farGroundR || !midP) return;
      const hovered = st.hover && st.hover.cell_id === cell.cell_id;

      drawList.push({
        z: midP.z,
        fn: () => {
          // Volumetric RF Beam Cone Faces
          const op = hovered ? 0.36 : (isDown ? 0.24 : isSleep ? 0.16 : 0.22);
          drawPoly(ctx, [panelP, farLeft, farRight], hexToRgba(col, op), hexToRgba(col, 0.72), hovered ? 2 : 1);
          drawPoly(ctx, [panelP, farLeft, farGroundL], hexToRgba(col, op * 0.6), hexToRgba(col, 0.35), 1);
          drawPoly(ctx, [panelP, farRight, farGroundR], hexToRgba(col, op * 0.6), hexToRgba(col, 0.35), 1);
          drawPoly(ctx, [farLeft, farRight, farGroundR, farGroundL], hexToRgba(col, op * 0.45), hexToRgba(col, 0.4), 1);

          // Animated RF Wavefront Pulses propagating through the cone
          for (let wv = 0; wv < 3; wv++) {
            const u = ((st.t * (isDown ? 0.35 : 0.7) + wv / 3) % 1);
            const dist = 22 + u * (beamLen - 24);
            const yDrop = panelPos[1] - 12 - u * 44;
            const wa = project(Math.cos(ang - spread * 0.9) * dist, yDrop, Math.sin(ang - spread * 0.9) * dist, w, h);
            const wb = project(Math.cos(ang + spread * 0.9) * dist, yDrop, Math.sin(ang + spread * 0.9) * dist, w, h);
            if (wa && wb) {
              ctx.strokeStyle = hexToRgba(col, (1 - u) * 0.85);
              ctx.lineWidth = isSleep ? 1.4 : 2.1;
              if (isSleep) ctx.setLineDash([4, 4]);
              ctx.beginPath(); ctx.moveTo(wa.x, wa.y); ctx.lineTo(wb.x, wb.y); ctx.stroke();
              ctx.setLineDash([]);
            }
          }

          // Sector Panel Antenna Head
          ctx.fillStyle = col;
          ctx.strokeStyle = '#ffffff';
          ctx.lineWidth = hovered ? 2 : 1;
          ctx.beginPath();
          ctx.roundRect ? ctx.roundRect(panelP.x - 5, panelP.y - 10, 10, 20, 3) : ctx.rect(panelP.x - 5, panelP.y - 10, 10, 20);
          ctx.fill();
          ctx.stroke();

          // Sector 3D Telemetry Tag
          const stateStr = ch === 'I' ? 'INCIDENT DOWN' : ch === 'M' ? 'PLANNED MW' : isSleep ? 'SLEEPING (0 GB)' : ch === 'X' ? 'DECOM' : 'RF CARRIER UP';
          const lbl = `${cell.cell_id} · ${cell.band_mhz}MHz · ${stateStr}`;
          ctx.font = '600 10.5px "JetBrains Mono", monospace';
          const tw = ctx.measureText(lbl).width + 12;
          ctx.fillStyle = light ? 'rgba(255,255,255,0.92)' : 'rgba(14,14,18,0.86)';
          ctx.strokeStyle = col;
          ctx.lineWidth = 1;
          ctx.fillRect(midP.x - tw / 2, midP.y - 10, tw, 18);
          ctx.strokeRect(midP.x - tw / 2, midP.y - 10, tw, 18);
          ctx.fillStyle = col;
          ctx.textAlign = 'center';
          ctx.fillText(lbl, midP.x, midP.y + 3);

          st.hits.push({ kind: 'cell', cell, site, x: midP.x, y: midP.y, r: 34 });
        },
      });
    });

    drawList.sort((a, b) => b.z - a.z).forEach((d) => d.fn());
  }

  /* ---------- Mode 3: 3D 48h Traffic x Vendor x Fault Skyline ---------- */
  function renderSkyline3D(ctx, w, h) {
    const cache = st.cache;
    const sky = cache.skyline;
    if (!sky.length) return;
    const nH = sky.length;
    const vendors = cache.vendors;
    const light = isLight();
    const drawList = [];

    const xSpan = 420;
    const dx = xSpan / nH;
    const laneZ = 68;
    const maxH = 148;
    const curHour = Math.floor(st.iv / cache.ivPerHour);

    // Base platform grid
    const pA = project(-xSpan * 0.53, 0, -laneZ * 1.6, w, h);
    const pB = project(xSpan * 0.53, 0, -laneZ * 1.6, w, h);
    const pC = project(xSpan * 0.53, 0, laneZ * 1.6, w, h);
    const pD = project(-xSpan * 0.53, 0, laneZ * 1.6, w, h);
    drawPoly(ctx, [pA, pB, pC, pD], light ? 'rgba(0,0,0,0.03)' : 'rgba(255,255,255,0.03)', css('--border'), 1);

    // Active Scrubber 3D Laser Slice
    const scX = -xSpan * 0.5 + (st.iv / Math.max(1, (st.doc.window.intervals || 576) - 1)) * xSpan;
    const s1 = project(scX, 0, -laneZ * 1.55, w, h);
    const s2 = project(scX, maxH + 26, -laneZ * 1.55, w, h);
    const s3 = project(scX, maxH + 26, laneZ * 1.55, w, h);
    const s4 = project(scX, 0, laneZ * 1.55, w, h);
    drawList.push({
      z: (s1 && s3) ? (s1.z + s3.z) * 0.5 : 0,
      fn: () => drawPoly(ctx, [s1, s2, s3, s4], hexToRgba(css('--ink'), 0.08), hexToRgba(css('--ink'), 0.75), 1.4),
    });

    st.hits = [];
    sky.forEach((row, hi) => {
      const x0 = -xSpan * 0.5 + hi * dx + 0.8;
      const x1 = x0 + dx - 1.6;
      const isCur = hi === curHour;

      vendors.forEach((v, vi) => {
        const zc = (vi - (vendors.length - 1) / 2) * laneZ;
        const z0 = zc - 16, z1 = zc + 16;
        const val = row.byVendor[v]?.gb || 0;
        const prb = row.byVendor[v]?.prb || 0;
        const bh = Math.max(4, (val / cache.maxHourGb) * maxH);
        const col = vendorColor(v);

        const b00 = project(x0, 0, z0, w, h), b10 = project(x1, 0, z0, w, h);
        const b11 = project(x1, 0, z1, w, h), b01 = project(x0, 0, z1, w, h);
        const t00 = project(x0, bh, z0, w, h), t10 = project(x1, bh, z0, w, h);
        const t11 = project(x1, bh, z1, w, h), t01 = project(x0, bh, z1, w, h);
        const center = project((x0 + x1) * 0.5, bh * 0.5, zc, w, h);
        if (!center) return;

        const hovered = st.hover && st.hover.hour === hi && st.hover.vendor === v;
        drawList.push({
          z: center.z,
          fn: () => {
            const topAlpha = hovered || isCur ? 0.96 : 0.78;
            const sideAlpha = hovered || isCur ? 0.72 : 0.44;
            const stroke = hovered ? '#ffffff' : hexToRgba(col, 0.85);
            drawPoly(ctx, [b01, b11, t11, t01], hexToRgba(col, sideAlpha), stroke, 0.6);
            drawPoly(ctx, [b10, b11, t11, t10], hexToRgba(col, sideAlpha * 0.75), stroke, 0.6);
            drawPoly(ctx, [b00, b01, t01, t00], hexToRgba(col, sideAlpha * 0.75), stroke, 0.6);
            drawPoly(ctx, [t00, t10, t11, t01], hexToRgba(col, topAlpha), stroke, hovered ? 1.5 : 0.8);
            st.hits.push({ kind: 'sky', hour: hi, vendor: v, row, gb: val, prb, x: center.x, y: center.y, r: 10 });
          },
        });
      });

      // Unplanned outage & sleeping spire on back ridge
      if (row.unplanned > 0 || row.sleeping > 0) {
        const spCol = row.unplanned > 0 ? css('--critical') : css('--sleep');
        const spBase = project((x0 + x1) * 0.5, 0, -laneZ * 1.45, w, h);
        const spH = clamp(24 + row.unplanned * 22 + row.sleeping * 16, 24, 128);
        const spTop = project((x0 + x1) * 0.5, spH, -laneZ * 1.45, w, h);
        if (spBase && spTop) {
          drawList.push({
            z: spBase.z,
            fn: () => {
              ctx.strokeStyle = spCol;
              ctx.lineWidth = 3;
              ctx.beginPath(); ctx.moveTo(spBase.x, spBase.y); ctx.lineTo(spTop.x, spTop.y); ctx.stroke();
              ctx.fillStyle = spCol;
              ctx.beginPath(); ctx.arc(spTop.x, spTop.y, 3.6, 0, Math.PI * 2); ctx.fill();
            },
          });
        }
      }
    });

    // Vendor lane labels
    vendors.forEach((v, vi) => {
      const zc = (vi - (vendors.length - 1) / 2) * laneZ;
      const lp = project(-xSpan * 0.56, 6, zc, w, h);
      if (lp) {
        drawList.push({
          z: lp.z,
          fn: () => {
            ctx.font = '600 11px "JetBrains Mono", monospace';
            ctx.fillStyle = vendorColor(v);
            ctx.textAlign = 'right';
            ctx.fillText(v, lp.x, lp.y);
          },
        });
      }
    });

    drawList.sort((a, b) => b.z - a.z).forEach((d) => d.fn());
  }

  function updateHud() {
    const hud = $id('ran3dHud');
    const stText = $id('ran3dSiteMeta');
    if (!hud || !st.cache) return;
    const degYaw = Math.round((((st.yaw * 180) / Math.PI) % 360 + 360) % 360);
    const degPitch = Math.round((st.pitch * 180) / Math.PI);
    let hoverHtml = 'Drag to orbit · Scroll to zoom · Click any tower/sector to inspect';
    if (st.hover) {
      if (st.hover.kind === 'site') {
        const s = st.hover.site;
        const chs = s.cells.map((c) => c.row[st.iv] || '.').join(' ');
        hoverHtml = `<b>${esc(s.site_id)}</b> · ${esc(s.vendor)} · ${esc(s.cluster)} · Sectors [${esc(chs)}] · ${s.unplannedCount} unplanned (${s.maxSev}) · ${s.sleepingCells.length} sleeping · Trust min ${s.minTrust.toFixed(1)}`;
      } else if (st.hover.kind === 'cell') {
        const c = st.hover.cell;
        hoverHtml = `<b>${esc(c.cell_id)}</b> · ${c.band_mhz} MHz · ${esc(c.vendor)} · Trust ${c.trust ? c.trust.quality_score.toFixed(1) : '—'}/100 · Click for full telemetry drawer`;
      } else if (st.hover.kind === 'sky') {
        hoverHtml = `<b>Hour ${st.hover.hour + 1}/${st.cache.nHours} · ${esc(st.hover.vendor)}</b> · ${st.hover.gb.toFixed(1)} GB carried · ${st.hover.prb.toFixed(1)}% PRB · ${st.hover.row.unplanned} incident(s) · Click to jump scrubber`;
      }
    }
    hud.innerHTML = `<span class="mono">AZ ${degYaw}° · EL ${degPitch}° · ${(st.zoom * 100).toFixed(0)}%</span><span>${hoverHtml}</span>`;
    if (stText && st.mode === 'mast') {
      const s = st.cache.siteMap[st.focusSite];
      if (s) stText.textContent = `${s.site_id} · ${s.vendor} · ${s.cluster} · ${s.unplannedCount} unplanned / ${s.sleepingCells.length} sleeping`;
    } else if (stText) {
      stText.textContent = `${st.cache.sites.length} sites · ${st.doc.summary.cells} directional cells`;
    }
  }

  function pickHover() {
    if (st.mouseX < 0 || !st.hits.length) { st.hover = null; return; }
    let best = null, bestD = Infinity;
    for (const h of st.hits) {
      const dx = st.mouseX - h.x, dy = st.mouseY - h.y;
      const d = Math.hypot(dx, dy);
      if (d <= h.r && d < bestD) { best = h; bestD = d; }
    }
    st.hover = best;
  }

  function drawFrame(now) {
    st.raf = requestAnimationFrame(drawFrame);
    if (!st.visible || !st.cache) return;
    const dt = st.lastFrame ? Math.min(0.05, (now - st.lastFrame) / 1000) : 0.016;
    st.lastFrame = now;
    st.t += dt;
    if (st.autoOrbit && !st.dragging) st.yaw += dt * 0.22;

    const cv = $id('ran3dCanvas');
    if (!cv) return;
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    const w = cv.clientWidth || 900;
    const h = cv.clientHeight || 420;
    if (cv.width !== Math.round(w * dpr) || cv.height !== Math.round(h * dpr)) {
      cv.width = Math.round(w * dpr);
      cv.height = Math.round(h * dpr);
    }
    const ctx = cv.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);

    if (st.mode === 'mast') renderMast3D(ctx, w, h);
    else if (st.mode === 'skyline') renderSkyline3D(ctx, w, h);
    else renderClusters3D(ctx, w, h);

    pickHover();
    cv.style.cursor = st.dragging ? 'grabbing' : (st.hover ? 'pointer' : 'grab');
    updateHud();
  }

  function setMode(m) {
    st.mode = m;
    document.querySelectorAll('#ran3dModeSeg button[data-m3d]').forEach((b) => b.classList.toggle('on', b.dataset.m3d === m));
    const metricWrap = $id('ran3dMetricWrap');
    const siteWrap = $id('ran3dSiteWrap');
    if (metricWrap) metricWrap.hidden = m !== 'clusters';
    if (siteWrap) siteWrap.hidden = m !== 'mast';
    if (m === 'skyline') { st.yaw = -0.35; st.pitch = 0.48; st.zoom = 1.05; }
    else if (m === 'mast') { st.yaw = -0.55; st.pitch = 0.36; st.zoom = 1.15; }
    else { st.yaw = -0.62; st.pitch = 0.56; st.zoom = 1.0; }
  }

  function populateSelectors() {
    const sel = $id('ran3dSiteSel');
    if (!sel || !st.cache) return;
    const sorted = st.cache.sites.slice().sort((a, b) =>
      ((b.unplannedCount * 10 + b.sleepingCells.length * 8) - (a.unplannedCount * 10 + a.sleepingCells.length * 8)) || a.site_id.localeCompare(b.site_id)
    );
    sel.innerHTML = sorted.map((s) => {
      const tag = s.unplannedCount ? ` [${s.maxSev}×${s.unplannedCount}]` : s.sleepingCells.length ? ' [SLEEP]' : '';
      return `<option value="${esc(s.site_id)}">${esc(s.site_id)} · ${esc(s.vendor)}${tag}</option>`;
    }).join('');
    if (!st.focusSite || !st.cache.siteMap[st.focusSite]) st.focusSite = (st.cache.topP1 || st.cache.sites[0]).site_id;
    sel.value = st.focusSite;
  }

  function wireOnce() {
    if (st.wired) return;
    const cv = $id('ran3dCanvas');
    if (!cv) return;
    st.wired = true;

    cv.addEventListener('pointerdown', (e) => {
      st.dragging = true;
      st.dragMoved = false;
      st.lastX = e.clientX;
      st.lastY = e.clientY;
      cv.setPointerCapture?.(e.pointerId);
    });
    window.addEventListener('pointermove', (e) => {
      const rect = cv.getBoundingClientRect();
      st.mouseX = e.clientX - rect.left;
      st.mouseY = e.clientY - rect.top;
      if (!st.dragging) return;
      const dx = e.clientX - st.lastX, dy = e.clientY - st.lastY;
      if (Math.hypot(dx, dy) > 3) st.dragMoved = true;
      st.yaw += dx * 0.008;
      st.pitch = clamp(st.pitch + dy * 0.006, 0.12, 1.32);
      st.lastX = e.clientX;
      st.lastY = e.clientY;
    });
    window.addEventListener('pointerup', () => {
      if (st.dragging && !st.dragMoved && st.hover) {
        const h = st.hover;
        if (h.kind === 'site') {
          st.focusSite = h.site.site_id;
          const sel = $id('ran3dSiteSel'); if (sel) sel.value = h.site.site_id;
          setMode('mast');
          const inc = h.site.incidents.find((i) => !i.planned) || h.site.incidents[0];
          if (inc && typeof window.openIncident === 'function') window.openIncident(inc.id);
          else if (h.site.cells[0] && typeof window.openCell === 'function') window.openCell(h.site.cells[0].cell_id);
        } else if (h.kind === 'cell' && typeof window.openCell === 'function') {
          window.openCell(h.cell.cell_id);
        } else if (h.kind === 'sky' && typeof window.setIv === 'function') {
          const fl = $id('follow'); if (fl) fl.checked = false;
          window.setIv(h.row.i0);
        }
      }
      st.dragging = false;
    });
    cv.addEventListener('mouseleave', () => { st.mouseX = -1; st.mouseY = -1; st.hover = null; });
    cv.addEventListener('wheel', (e) => {
      e.preventDefault();
      st.zoom = clamp(st.zoom * (e.deltaY > 0 ? 0.92 : 1.09), 0.58, 2.2);
    }, { passive: false });

    $id('ran3dModeSeg')?.addEventListener('click', (e) => {
      const b = e.target.closest('button[data-m3d]');
      if (b) setMode(b.dataset.m3d);
    });
    $id('ran3dMetric')?.addEventListener('change', (e) => { st.metric = e.target.value; });
    $id('ran3dSiteSel')?.addEventListener('change', (e) => { st.focusSite = e.target.value; });
    $id('ran3dJumpP1')?.addEventListener('click', () => {
      if (!st.cache?.topP1) return;
      st.focusSite = st.cache.topP1.site_id;
      const sel = $id('ran3dSiteSel'); if (sel) sel.value = st.focusSite;
      setMode('mast');
    });
    $id('ran3dJumpSleep')?.addEventListener('click', () => {
      if (!st.cache?.topSleep) return;
      st.focusSite = st.cache.topSleep.site_id;
      const sel = $id('ran3dSiteSel'); if (sel) sel.value = st.focusSite;
      setMode('mast');
    });
    $id('ran3dOrbitBtn')?.addEventListener('click', (e) => {
      st.autoOrbit = !st.autoOrbit;
      e.currentTarget.classList.toggle('on', st.autoOrbit);
      e.currentTarget.textContent = st.autoOrbit ? '⟳ Auto-orbit' : '⏸ Paused';
    });
    $id('ran3dResetBtn')?.addEventListener('click', () => setMode(st.mode));

    if ('IntersectionObserver' in window) {
      new IntersectionObserver((ents) => {
        st.visible = ents.some((en) => en.isIntersecting);
      }, { threshold: 0.05 }).observe(cv);
    }
    st.raf = requestAnimationFrame(drawFrame);
  }

  NSRan3D.syncDoc = function (doc) {
    st.doc = doc;
    st.cache = buildCache(doc);
    populateSelectors();
    wireOnce();
  };
  NSRan3D.syncIv = function (iv) { st.iv = iv || 0; };
  NSRan3D.focusSite = function (siteId) {
    if (!siteId || !st.cache?.siteMap[siteId]) return;
    st.focusSite = siteId;
    const sel = $id('ran3dSiteSel'); if (sel) sel.value = siteId;
  };

  window.NSRan3D = NSRan3D;
})();
