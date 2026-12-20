import { describe, expect, it } from 'vitest';
import type { LiveAutoPosition, PickSlotItem } from '../types';
import type { DeskData, StarCoin } from './deskData';
import {
  angularDistance,
  buildTorusLinks,
  buildTorusNodes,
  classifyTorusCategory,
  computeCameraMatrix,
  computeConduitPulseSchedule,
  computeDepthCue,
  computeSpikeLengthPx,
  computeTorusSilhouette,
  CONDUIT_MIN_VIEWPORT_PX,
  CONDUIT_PULSE_DURATION_MS,
  CONDUIT_PULSE_FADE_MS,
  CONDUIT_PULSE_INTERVAL_MS,
  diffTorusLinks,
  evalHornStrandPoint,
  generateHornStrands,
  hashSymbol,
  hitTestTorusNodes,
  precomputeHornStrands,
  projectTorusPoint,
  resolveAlignedTorusLayout,
  resolveConduitStartPoint,
  resolveNearSidePoloidalAngle,
  resolveTorusVerticalCenter,
  selectHighlightStrandIndices,
  shortRuleTag,
  shouldRenderOrderConduits,
  symbolPoloidalAngle,
  symbolToroidalAngle,
  TORUS_ALIGNED_TOP_MARGIN_MIN_PX,
  TORUS_CAM_DIST_RATIO,
  TORUS_CANDIDATE_SPIKE_MIN_PX,
  TORUS_COLORS,
  TORUS_EXIT_MS,
  TORUS_HELIX_MAX_RAD,
  TORUS_HELIX_MIN_RAD,
  TORUS_HIGHLIGHT_BUNDLE_COUNT,
  TORUS_LEGEND,
  TORUS_MINOR_RATIO,
  TORUS_SPIKE_MAX_PX,
  TORUS_SPIKE_MIN_PX,
  TORUS_STRAND_COUNT,
  TORUS_STRAND_FALLBACK_COUNT,
  TORUS_TOP_MARGIN_MIN_PX,
  TORUS_VERTICAL_CENTER_RATIO,
  TORUS_VERTICAL_CENTER_SAFE_RATIO,
  TORUS_VIEW_Y_RAD,
  torusPoint3D,
} from './starMapTorus';

function makeStar(overrides: Partial<StarCoin> = {}): StarCoin {
  return {
    symbol: 'TEST-USDT-SWAP',
    live_phase: 'rally',
    color_band: 'other',
    vol_x: 5.0,
    rank: null,
    price: 1.0,
    change_24h: 0.1,
    cycle_rise: 0.2,
    oi_coins_multiple: 1.2,
    ls: 1.0,
    tp: 1.0,
    funding: 0.0001,
    oi: 1_000_000,
    oi_coins: 1_000_000,
    squeeze_funding_bps: null,
    top_watch_at: null,
    is_lit: false,
    has_open_cycle: true,
    ...overrides,
  };
}

function makeSlot(overrides: Partial<PickSlotItem> = {}): PickSlotItem {
  return {
    slot_index: 1,
    symbol: 'BTW-USDT-SWAP',
    direction: 'long',
    source: 'feature',
    rule_tier: 1,
    rule_sources: ['s1_slow'],
    rule_tags: ['S1 慢逼空'],
    strength: 1.5,
    badge: null,
    sample_n: 20,
    entered_at: '2026-12-15T14:00:00Z',
    price_at_enter: 0.44,
    current_price: 0.46,
    ret_since_entry: 0.045,
    jev_visible: true,
    jev_chosen: false,
    jev_prob: null,
    jev_tp_prob: null,
    ...overrides,
  };
}

function makePos(overrides: Partial<LiveAutoPosition> = {}): LiveAutoPosition {
  return {
    id: 1,
    symbol: 'BTW-USDT-SWAP',
    side: 'long',
    status: 'open',
    entry_time: '2026-12-15T13:00:00Z',
    entry_px: 0.44,
    current_px: 0.46,
    size: 500,
    sl_px: 0.396,
    pnl_usdt: 12.0,
    return_pct: 0.045,
    source: 'jev',
    exit_status: 'none',
    exit_signal: null,
    exit_signal_label: null,
    ...overrides,
  };
}

describe('starMapTorus pure geometry & projection', () => {
  it('computes unit surface normals and finite perspective projections that respond to yaw', () => {
    const majorR = 140;
    const minorR = majorR * TORUS_MINOR_RATIO;
    const pA = torusPoint3D(0.5, 1.1, majorR, minorR, 0);
    const nLen = Math.hypot(pA.nx, pA.ny, pA.nz);
    expect(nLen).toBeCloseTo(1, 5);

    const proj0 = projectTorusPoint(0.5, 1.1, majorR, minorR, 0, 260, 220);
    const proj1 = projectTorusPoint(0.5, 1.1, majorR, minorR, 0.8, 260, 220);
    expect(Number.isFinite(proj0.x)).toBe(true);
    expect(Number.isFinite(proj0.y)).toBe(true);
    expect(proj0.depthNorm).toBeGreaterThanOrEqual(0);
    expect(proj0.depthNorm).toBeLessThanOrEqual(1);
    expect(Math.hypot(proj1.x - proj0.x, proj1.y - proj0.y)).toBeGreaterThan(5);

    // Real perspective (~3.2x camera distance): near half is visibly larger than far half.
    expect(TORUS_CAM_DIST_RATIO).toBeCloseTo(3.2, 2);
    const samples = Array.from({ length: 32 }, (_, i) =>
      projectTorusPoint((i / 32) * Math.PI * 2, 0, majorR, minorR, 0.5, 260, 220),
    );
    const front = samples.reduce((a, b) => (b.z > a.z ? b : a));
    const back = samples.reduce((a, b) => (b.z < a.z ? b : a));
    expect(front.scale).toBeGreaterThan(back.scale * 1.6);
    expect(front.depthNorm).toBeGreaterThan(back.depthNorm);
  });

  it('computes smooth perspective depth cue ramp (alpha 0.05-0.40, width 0.6-1.2 px, dot scale 0.6-1.4x)', () => {
    const farCue = computeDepthCue(0);
    const midCue = computeDepthCue(0.5);
    const nearCue = computeDepthCue(1);
    expect(farCue.strandAlpha).toBeCloseTo(0.05, 5);
    expect(nearCue.strandAlpha).toBeCloseTo(0.4, 5);
    expect(midCue.strandAlpha).toBeGreaterThan(farCue.strandAlpha);
    expect(midCue.strandAlpha).toBeLessThan(nearCue.strandAlpha);

    expect(farCue.strandWidth).toBeCloseTo(0.6, 5);
    expect(nearCue.strandWidth).toBeCloseTo(1.2, 5);
    expect(farCue.dotScale).toBeCloseTo(0.6, 5);
    expect(nearCue.dotScale).toBeCloseTo(1.4, 5);
    expect(farCue.spikeAlpha).toBeCloseTo(0.25, 5);
    expect(nearCue.spikeAlpha).toBeCloseTo(1.0, 5);
  });

  it('generates 2,500 helical poloidal strands (25-60 deg advance, ~70/30 sign mix) converging into the slit hole', () => {
    const a = generateHornStrands();
    const b = generateHornStrands();
    expect(a.length).toBe(TORUS_STRAND_COUNT);
    expect(a[0]).toEqual(b[0]);
    expect(a[a.length - 1]).toEqual(b[b.length - 1]);

    // Every strand advances 25-60 deg toroidally over one poloidal loop, mixed ~70/30 across both directions.
    let posCount = 0;
    for (const s of a) {
      const mag = Math.abs(s.helixAdvance);
      expect(mag).toBeGreaterThanOrEqual(TORUS_HELIX_MIN_RAD - 1e-6);
      expect(mag).toBeLessThanOrEqual(TORUS_HELIX_MAX_RAD + 1e-6);
      if (s.helixAdvance > 0) posCount++;
    }
    const posShare = posCount / a.length;
    expect(posShare).toBeGreaterThan(0.62);
    expect(posShare).toBeLessThan(0.78);

    // Every helical loop sweeps across toroidal angle (curved arc, not radial spoke) and stops cleanly at the inner throat (none crossing the opening).
    const innerRingFloor = 1 - TORUS_MINOR_RATIO;
    for (let i = 0; i < 60; i++) {
      const s = a[i * 40];
      const startPt = evalHornStrandPoint(s, -Math.PI * 0.5, TORUS_MINOR_RATIO);
      const endPt = evalHornStrandPoint(s, Math.PI * 1.5, TORUS_MINOR_RATIO);
      const outer = evalHornStrandPoint(s, 0, TORUS_MINOR_RATIO);
      const hole = evalHornStrandPoint(s, Math.PI, TORUS_MINOR_RATIO);
      const uStart = Math.atan2(startPt.y, startPt.x);
      const uEnd = Math.atan2(endPt.y, endPt.x);
      const uOuter = Math.atan2(outer.y, outer.x);
      const uHole = Math.atan2(hole.y, hole.x);
      expect(outer.ring).toBeGreaterThan(1.6);
      // Inner throat sits strictly on the torus surface (ring == 1 - TORUS_MINOR_RATIO), never crossing into the hole.
      expect(hole.ring).toBeCloseTo(innerRingFloor, 5);
      // Full 2pi poloidal loop advances toroidally by exact |helixAdvance| (25-60 deg).
      expect(angularDistance(uStart, uEnd)).toBeCloseTo(Math.abs(s.helixAdvance), 5);
      // Front half-arc from outer rim to slit hole curves noticeably (> 6 deg).
      expect(angularDistance(uOuter, uHole)).toBeGreaterThan((6 * Math.PI) / 180);
    }

    const fallback = generateHornStrands(TORUS_STRAND_FALLBACK_COUNT);
    const pre = precomputeHornStrands(fallback, 20, TORUS_MINOR_RATIO);
    expect(pre.segCount).toBe(TORUS_STRAND_FALLBACK_COUNT * 20);
    expect(pre.ringMid.length).toBe(pre.segCount);
    expect(pre.strandU0.length).toBe(pre.segCount);
  });

  it('computes a 32-38 deg tilted 3D horn silhouette with egg-shaped outline and visible vertical slit right of centre', () => {
    const viewYDeg = (TORUS_VIEW_Y_RAD * 180) / Math.PI;
    expect(viewYDeg).toBeGreaterThanOrEqual(32);
    expect(viewYDeg).toBeLessThanOrEqual(38);

    const cam = computeCameraMatrix();
    expect(Math.hypot(cam.m00, cam.m10, cam.m20)).toBeCloseTo(1, 5);
    expect(Math.hypot(cam.m02, cam.m12, cam.m22)).toBeCloseTo(1, 5);

    const sil = computeTorusSilhouette();
    expect(sil.outer.length).toBeGreaterThanOrEqual(80);
    expect(sil.hole.length).toBeGreaterThanOrEqual(48);
    // Egg-shaped vertical disc (slightly taller than wide) with open vertical almond slit right of visual centre.
    expect(sil.width / sil.height).toBeGreaterThan(0.84);
    expect(sil.width / sil.height).toBeLessThan(0.96);
    expect(sil.holeCenterX).toBeGreaterThan(sil.centerX + 0.2);
    // Clearly visible vertical almond slit (scales proportionally with shrunk ~50% height disc: ~22-28 px wide at 1440).
    expect(sil.holeWidth).toBeGreaterThan(sil.width * 0.06);
    expect(sil.holeWidth).toBeLessThan(sil.width * 0.11);
    expect(sil.holeHeight).toBeGreaterThan(sil.holeWidth * 1.8);
    expect(sil.holeHeight).toBeGreaterThan(sil.height * 0.13);
    expect(sil.holeHeight).toBeLessThan(sil.height * 0.22);
  });

  it('places the torus vertical centre at 44% of stage height and falls back to 46%+ when top tentacles need 12px margin', () => {
    expect(TORUS_VERTICAL_CENTER_RATIO).toBeCloseTo(0.44, 5);
    expect(TORUS_VERTICAL_CENTER_SAFE_RATIO).toBeCloseTo(0.46, 5);
    expect(TORUS_TOP_MARGIN_MIN_PX).toBe(12);

    // Desktop 1440 (840px tall stage, ~50% disc + 60px top tentacle => 276px top reach): stays at 44% with ample margin.
    const deskCy = resolveTorusVerticalCenter(840, 276);
    expect(deskCy).toBeCloseTo(840 * 0.44, 5);
    expect(deskCy - 276).toBeGreaterThanOrEqual(12);

    // Mobile 390 (436px tall stage): 175px reach fits cleanly at 44% (191.8 - 175 = 16.8 >= 12).
    expect(resolveTorusVerticalCenter(436, 175)).toBeCloseTo(436 * 0.44, 5);

    // When 44% would dip below 12px margin (185px reach -> 191.8 - 185 = 6.8 < 12), uses 46% (200.6 - 185 = 15.6 >= 12).
    const safeCy = resolveTorusVerticalCenter(436, 185);
    expect(safeCy).toBeCloseTo(436 * 0.46, 5);
    expect(safeCy - 185).toBeGreaterThanOrEqual(12);

    // Extreme top tentacle nudges just enough (capped at 50%) to avoid clipping.
    const nudgedCy = resolveTorusVerticalCenter(436, 195);
    expect(nudgedCy).toBeCloseTo(207, 5);
    expect(nudgedCy).toBeLessThanOrEqual(436 * 0.5);
    expect(nudgedCy - 195).toBeGreaterThanOrEqual(12);
  });

  it('aligns top of torus silhouette with 2nd order slot card on wide layouts and shrinks disc rather than misaligning when tentacles are tight', () => {
    expect(TORUS_ALIGNED_TOP_MARGIN_MIN_PX).toBe(8);
    const silH = 3.7;

    // Normal wide layout: slot 2 top is 128 px below stage top, top tentacles stick 56 px above disc -> exact alignment, no shrink.
    const normal = resolveAlignedTorusLayout(900, 120, silH, 128, 56);
    expect(normal.aligned).toBe(true);
    expect(normal.discTopY).toBeCloseTo(128, 5);
    expect(normal.majorR).toBeCloseTo(120, 5);
    expect(normal.tentacleScale).toBeCloseTo(1, 5);
    expect(normal.visCy - (normal.majorR * silH) * 0.5).toBeCloseTo(128, 5);
    expect(normal.discTopY - 56 * normal.tentacleScale).toBeGreaterThanOrEqual(8);

    // Tight top clearance: slot 2 top is 50 px, top tentacles stick 60 px above disc -> shrinks disc & tentacles rather than misaligning.
    const tight = resolveAlignedTorusLayout(900, 120, silH, 50, 60);
    expect(tight.discTopY).toBeCloseTo(50, 5);
    expect(tight.majorR).toBeLessThan(120);
    expect(tight.tentacleScale).toBeCloseTo((50 - 8) / 60, 5);
    expect(tight.discTopY - 60 * tight.tentacleScale).toBeGreaterThanOrEqual(8 - 1e-6);

    // Tight bottom clearance: short stage -> shrinks majorR while keeping top edge aligned to slot 2.
    const shortBottom = resolveAlignedTorusLayout(560, 120, silH, 130, 55);
    expect(shortBottom.discTopY).toBeCloseTo(130, 5);
    expect(shortBottom.majorR).toBeLessThan(120);
    expect(shortBottom.discTopY + shortBottom.majorR * silH).toBeLessThanOrEqual(560 - 64 - 8 + 1e-4);

    // Degenerate tiny target top (20 px) -> clamps discTopY after shrinking so top tentacles never clip (< 8 px).
    const extreme = resolveAlignedTorusLayout(900, 120, silH, 20, 60);
    expect(extreme.majorR).toBeLessThan(120);
    expect(extreme.discTopY - 60 * extreme.tentacleScale).toBeGreaterThanOrEqual(8 - 1e-6);
  });

  it('maps activity vol_x to longer clamped tentacle lengths (18-60 px, candidates/held >= 36 px) and outward tips', () => {
    expect(TORUS_SPIKE_MIN_PX).toBe(18);
    expect(TORUS_SPIKE_MAX_PX).toBe(60);
    expect(TORUS_CANDIDATE_SPIKE_MIN_PX).toBe(36);
    expect(computeSpikeLengthPx(null, 'other')).toBe(TORUS_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(0, 'other')).toBe(TORUS_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(0, 'pool_long')).toBeGreaterThanOrEqual(TORUS_CANDIDATE_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(null, 'pool_short')).toBeGreaterThanOrEqual(TORUS_CANDIDATE_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(null, 'held')).toBeGreaterThanOrEqual(TORUS_CANDIDATE_SPIKE_MIN_PX);
    const sLow = computeSpikeLengthPx(1.5, 'other');
    const sMid = computeSpikeLengthPx(8.0, 'other');
    const sHigh = computeSpikeLengthPx(25.0, 'other');
    expect(sLow).toBeGreaterThan(TORUS_SPIKE_MIN_PX);
    expect(sMid).toBeGreaterThan(sLow);
    expect(sHigh).toBeLessThanOrEqual(TORUS_SPIKE_MAX_PX);
    expect(computeSpikeLengthPx(500, 'held')).toBe(TORUS_SPIKE_MAX_PX);

    // Outward normal tip extends away from the surface base point.
    const proj = projectTorusPoint(0.2, 0, 120, 120 * TORUS_MINOR_RATIO, 0, 300, 300, undefined, undefined, undefined, 42);
    expect(Math.hypot((proj.tipX ?? proj.x) - proj.x, (proj.tipY ?? proj.y) - proj.y)).toBeGreaterThan(20);
  });

  it('clamps all contract tentacles to the outer half of the tube (cos(v) > 0, never in throat) and keeps candidates/held near-side', () => {
    const cam = computeCameraMatrix();
    const majorR = 120;
    const minorR = majorR * TORUS_MINOR_RATIO;
    // All natural phase bands land strictly on the outer half (normal pointing away from axis, cos(v) > 0.2).
    for (const ph of ['launch', 'rally', 'pullback', 'decline', 'range'] as const) {
      for (const sym of ['BTW-USDT-SWAP', 'EDEN-USDT-SWAP', 'MEME-USDT-SWAP', 'BARD-USDT-SWAP']) {
        const v = symbolPoloidalAngle(sym, ph);
        expect(Math.cos(v)).toBeGreaterThan(0.2);
      }
    }
    // Sweep across full (u, v, yaw) grid — every resolved angle must be BOTH near-side AND on the outer half (never in throat).
    for (let iu = 0; iu < 16; iu++) {
      const u = (iu / 16) * Math.PI * 2;
      for (let iv = 0; iv < 8; iv++) {
        const v = (iv / 8) * Math.PI * 2;
        const resolvedV = resolveNearSidePoloidalAngle(u, v, 0.6, cam);
        const proj = projectTorusPoint(u, resolvedV, majorR, minorR, 0.6, 300, 300);
        expect(Math.cos(resolvedV)).toBeGreaterThan(0.2);
        expect(proj.isFront).toBe(true);
        expect(proj.facing).toBeGreaterThanOrEqual(0.14 - 1e-4);
      }
    }
    // Already front-facing outer-half point is left untouched.
    const frontV = Math.PI * 0.25;
    expect(resolveNearSidePoloidalAngle(0.4, frontV, 0, cam)).toBe(frontV);
  });

  it('selects the ~30 nearest strands around target toroidal angle u (including 0/2pi wrap)', () => {
    const strands = generateHornStrands(TORUS_STRAND_COUNT);
    const nearSeam = selectHighlightStrandIndices(strands, 0.01, TORUS_HIGHLIGHT_BUNDLE_COUNT);
    expect(nearSeam.indices).toHaveLength(TORUS_HIGHLIGHT_BUNDLE_COUNT);
    expect(nearSeam.halfWidth).toBeGreaterThan(0);
    // Must wrap cleanly across 2pi -> includes strands with u0 near 2pi as well as near 0.
    const pickedU = nearSeam.indices.map(idx => strands[idx].u0);
    expect(pickedU.some(u => u > Math.PI * 1.9)).toBe(true);
    expect(pickedU.some(u => u < 0.1)).toBe(true);
    for (const u of pickedU) {
      expect(angularDistance(u, 0.01)).toBeLessThanOrEqual(nearSeam.halfWidth);
    }
  });

  it('produces stable symbol hashes and distinct poloidal phase bands', () => {
    const h1 = hashSymbol('BTW-USDT-SWAP');
    const h2 = hashSymbol('BTW-USDT-SWAP');
    const h3 = hashSymbol('EDEN-USDT-SWAP');
    expect(h1).toBe(h2);
    expect(h1).not.toBe(h3);

    const u = symbolToroidalAngle('BTW-USDT-SWAP');
    expect(u).toBe(symbolToroidalAngle('BTW-USDT-SWAP'));
    expect(u).toBeGreaterThanOrEqual(0);
    expect(u).toBeLessThan(Math.PI * 2);

    const vLaunch = symbolPoloidalAngle('BTC-USDT-SWAP', 'launch');
    const vRally = symbolPoloidalAngle('BTC-USDT-SWAP', 'rally');
    const vPullback = symbolPoloidalAngle('BTC-USDT-SWAP', 'pullback');
    const vDecline = symbolPoloidalAngle('BTC-USDT-SWAP', 'decline');
    const vRange = symbolPoloidalAngle('BTC-USDT-SWAP', 'range');
    const uniqueBands = new Set([vLaunch, vRally, vPullback, vDecline, vRange]);
    expect(uniqueBands.size).toBe(5);
  });
});

describe('starMapTorus category mapping, legend, links, and diffing', () => {
  it('enforces current-rules category precedence and exposes only the 6 current legend items', () => {
    const starTopAndAvoid = makeStar({ top_type: 't1_blowoff', hint_avoid: true, is_lit: true });
    expect(classifyTorusCategory(starTopAndAvoid, makeSlot(), makePos())).toBe('held');
    expect(classifyTorusCategory(starTopAndAvoid, makeSlot({ direction: 'long' }), undefined)).toBe('pool_long');
    expect(classifyTorusCategory(starTopAndAvoid, makeSlot({ direction: 'short' }), undefined)).toBe('pool_short');
    expect(classifyTorusCategory(starTopAndAvoid, undefined, undefined)).toBe('top_signal');
    expect(classifyTorusCategory(makeStar({ is_lit: true }), undefined, undefined)).toBe('top_signal');
    expect(classifyTorusCategory(makeStar({ hint_avoid: true }), undefined, undefined)).toBe('avoid');
    expect(classifyTorusCategory(makeStar(), undefined, undefined)).toBe('other');

    const legendLabels = TORUS_LEGEND.map(item => item.label);
    expect(legendLabels).toEqual(['持仓', '候选·做多', '候选·做空', '见顶信号', '别碰', '其他']);
    expect(legendLabels.join('|')).not.toMatch(/逼空·火箭|负费率·散户偏多|空头拥挤/);
  });

  it('builds nodes including held/pool coins absent from stars and prioritises jev_visible up to 15', () => {
    const data = {
      stars: [makeStar({ symbol: 'BTW-USDT-SWAP', live_phase: 'rally' })],
      extra_coins: {},
    } as unknown as DeskData;
    const slots: PickSlotItem[] = Array.from({ length: 18 }, (_, i) =>
      makeSlot({
        slot_index: i + 1,
        symbol: i === 0 ? 'BTW-USDT-SWAP' : `C${i + 1}-USDT-SWAP`,
        direction: i === 1 ? 'short' : 'long',
        rule_sources: i === 1 ? ['t4_long_crowd'] : i === 0 ? ['s1_slow'] : ['s4_build'],
        rule_tags: i === 1 ? ['T4 多头拥挤回落'] : i === 0 ? ['S1 慢逼空'] : ['S4 加仓拉升·未拥挤'],
        jev_visible: i < 12,
      }),
    );
    const positions = [makePos({ symbol: 'BTW-USDT-SWAP', side: 'long' }), makePos({ id: 2, symbol: 'NEW-USDT-SWAP', side: 'short' })];

    const nodes = buildTorusNodes(data, slots, positions);
    expect(nodes.find(n => n.symbol === 'NEW-USDT-SWAP')?.category).toBe('held');
    expect(nodes.find(n => n.symbol === 'NEW-USDT-SWAP')?.ringColor).toBe(TORUS_COLORS.pool_short);
    expect(nodes.find(n => n.symbol === 'C2-USDT-SWAP')?.category).toBe('pool_short');

    const links = buildTorusLinks(data, slots, positions, 12, 15);
    // 2 held + 15 pool (BTW long is deduplicated into its held link).
    expect(links.filter(l => l.isHeld)).toHaveLength(2);
    expect(links.filter(l => !l.isHeld)).toHaveLength(15);
    expect(links[0].label).toBe('持仓 BTW 多 S1');
    expect(links[1].label).toBe('持仓 NEW 空');
    expect(links[2].label).toBe('C2 空 T4');
    expect(shortRuleTag(slots[2])).toBe('S4');
  });

  it('diffs added and removed candidate links with enter/steady/exit animation states', () => {
    const slotA = makeSlot({ symbol: 'A-USDT-SWAP', direction: 'long', slot_index: 1 });
    const slotB = makeSlot({ symbol: 'B-USDT-SWAP', direction: 'short', slot_index: 2, rule_sources: ['t4_long_crowd'] });
    const slotC = makeSlot({ symbol: 'C-USDT-SWAP', direction: 'long', slot_index: 3 });

    const list1 = buildTorusLinks(undefined, [slotA, slotB], undefined);
    const s0 = diffTorusLinks([], list1, 1000, true);
    expect(s0.map(s => [s.key, s.mode])).toEqual([
      ['A-USDT-SWAP:long', 'steady'],
      ['B-USDT-SWAP:short', 'steady'],
    ]);

    // B removed, C added at t=2000 -> A steady, C enter, B exit.
    const list2 = buildTorusLinks(undefined, [slotA, slotC], undefined);
    const s1 = diffTorusLinks(s0, list2, 2000, false);
    expect(s1.find(s => s.key === 'A-USDT-SWAP:long')?.mode).toBe('steady');
    expect(s1.find(s => s.key === 'C-USDT-SWAP:long')?.mode).toBe('enter');
    expect(s1.find(s => s.key === 'B-USDT-SWAP:short')?.mode).toBe('exit');

    // After exit duration elapses, B is pruned; re-adding B restarts enter.
    const s2 = diffTorusLinks(s1, list2, 2000 + TORUS_EXIT_MS + 10, false);
    expect(s2.find(s => s.key === 'B-USDT-SWAP:short')).toBeUndefined();
    const s3 = diffTorusLinks(s1, [list1[0], list1[1]], 2200, false);
    expect(s3.find(s => s.key === 'B-USDT-SWAP:short')?.mode).toBe('enter');
  });

  it('hit-tests closest projected nodes within hit radius and favours front/candidate nodes', () => {
    const nodes = buildTorusNodes(
      { stars: [makeStar({ symbol: 'OTHER-USDT-SWAP' }), makeStar({ symbol: 'BTW-USDT-SWAP' })] } as unknown as DeskData,
      [makeSlot({ symbol: 'BTW-USDT-SWAP', direction: 'long' })],
      undefined,
    );
    const otherNode = nodes.find(n => n.symbol === 'OTHER-USDT-SWAP')!;
    const poolNode = nodes.find(n => n.symbol === 'BTW-USDT-SWAP')!;
    const projected = [
      {
        node: otherNode,
        proj: { x: 100, y: 100, z: -20, scale: 0.9, depthNorm: 0.3, facing: -0.5, isFront: false },
      },
      {
        node: poolNode,
        proj: { x: 102, y: 100, z: 40, scale: 1.1, depthNorm: 0.8, facing: 0.8, isFront: true },
      },
    ];
    expect(hitTestTorusNodes(101, 100, projected, 12)?.symbol).toBe('BTW-USDT-SWAP');
    expect(hitTestTorusNodes(200, 200, projected, 12)).toBeNull();
  });

  it('schedules sequential order-conduit pulses (1.2 s draw-on, 0.4 s fade-out, alpha=0 at rest, 5 s spacing)', () => {
    expect(CONDUIT_PULSE_INTERVAL_MS).toBe(5000);
    expect(CONDUIT_PULSE_DURATION_MS).toBe(1200);
    expect(CONDUIT_PULSE_FADE_MS).toBe(400);

    // Zero conduits -> always idle and completely invisible (lineAlpha = 0).
    expect(computeConduitPulseSchedule(0, 600)).toEqual({
      activeIndex: -1,
      progress: 0,
      intensity: 0,
      drawFraction: 0,
      lineAlpha: 0,
    });

    // Single conduit -> draws on [0, 1.2s), fades out [1.2s, 1.6s), completely invisible [1.6s, 5s).
    const singleMid = computeConduitPulseSchedule(1, 600);
    expect(singleMid.activeIndex).toBe(0);
    expect(singleMid.progress).toBeCloseTo(0.5, 5);
    expect(singleMid.drawFraction).toBeCloseTo(0.5, 5);
    expect(singleMid.intensity).toBeCloseTo(1, 5);
    expect(singleMid.lineAlpha).toBeCloseTo(1, 5);

    // Fade-out window [1200, 1600): full line drawn, glow gone, lineAlpha fades smoothly to 0.
    const fadeStart = computeConduitPulseSchedule(1, 1200);
    expect(fadeStart.activeIndex).toBe(0);
    expect(fadeStart.drawFraction).toBe(1);
    expect(fadeStart.intensity).toBe(0);
    expect(fadeStart.lineAlpha).toBeCloseTo(1, 5);
    const fadeMid = computeConduitPulseSchedule(1, 1400);
    expect(fadeMid.activeIndex).toBe(0);
    expect(fadeMid.drawFraction).toBe(1);
    expect(fadeMid.intensity).toBe(0);
    expect(fadeMid.lineAlpha).toBeCloseTo(0.25, 5);

    // Outside pulse+fade window -> strictly invisible (lineAlpha = 0, activeIndex = -1).
    const idleAfterFade = computeConduitPulseSchedule(1, 1600);
    expect(idleAfterFade.activeIndex).toBe(-1);
    expect(idleAfterFade.lineAlpha).toBe(0);
    expect(idleAfterFade.intensity).toBe(0);
    expect(idleAfterFade.drawFraction).toBe(0);
    expect(computeConduitPulseSchedule(1, 4999).lineAlpha).toBe(0);

    const singleRepeat = computeConduitPulseSchedule(1, 5600);
    expect(singleRepeat.activeIndex).toBe(0);
    expect(singleRepeat.progress).toBeCloseTo(0.5, 5);
    expect(singleRepeat.lineAlpha).toBeCloseTo(1, 5);

    // Three conduits -> #0 in [0, 1.6s), quiet [1.6s, 5s), #1 in [5s, 6.6s), #2 in [10s, 11.6s), wraps at 15s.
    expect(computeConduitPulseSchedule(3, 0).activeIndex).toBe(0);
    expect(computeConduitPulseSchedule(3, 1199).activeIndex).toBe(0);
    expect(computeConduitPulseSchedule(3, 1599).activeIndex).toBe(0);
    expect(computeConduitPulseSchedule(3, 1599).lineAlpha).toBeGreaterThan(0);
    expect(computeConduitPulseSchedule(3, 1600).activeIndex).toBe(-1);
    expect(computeConduitPulseSchedule(3, 1600).lineAlpha).toBe(0);
    expect(computeConduitPulseSchedule(3, 4999).lineAlpha).toBe(0);

    const secondStart = computeConduitPulseSchedule(3, 5000);
    expect(secondStart.activeIndex).toBe(1);
    expect(secondStart.progress).toBeCloseTo(0, 5);
    expect(secondStart.drawFraction).toBeCloseTo(0, 5);
    expect(computeConduitPulseSchedule(3, 5600).intensity).toBeCloseTo(1, 5);
    expect(computeConduitPulseSchedule(3, 6600).activeIndex).toBe(-1);
    expect(computeConduitPulseSchedule(3, 6600).lineAlpha).toBe(0);

    const thirdQuarter = computeConduitPulseSchedule(3, 10300);
    expect(thirdQuarter.activeIndex).toBe(2);
    expect(thirdQuarter.progress).toBeCloseTo(0.25, 5);
    expect(thirdQuarter.drawFraction).toBeCloseTo(0.25, 5);
    expect(thirdQuarter.intensity).toBeGreaterThan(0.5);
    expect(computeConduitPulseSchedule(3, 11600).activeIndex).toBe(-1);
    expect(computeConduitPulseSchedule(3, 11600).lineAlpha).toBe(0);

    // Wraps cleanly back to #0 at 15,000 ms.
    const wrapped = computeConduitPulseSchedule(3, 15600);
    expect(wrapped.activeIndex).toBe(0);
    expect(wrapped.progress).toBeCloseTo(0.5, 5);
    expect(wrapped.lineAlpha).toBeCloseTo(1, 5);
  });

  it('gates order conduits to wide desktop layouts (>= 1100 px) with OrdersPanel beside StarMap', () => {
    expect(CONDUIT_MIN_VIEWPORT_PX).toBe(1100);
    expect(shouldRenderOrderConduits(1440, 960, 974, 340)).toBe(true);
    expect(shouldRenderOrderConduits(1100, 720, 734, 300)).toBe(true);
    // Below 1100 px -> always hidden, even if orders were beside starmap.
    expect(shouldRenderOrderConduits(1099, 720, 734, 300)).toBe(false);
    expect(shouldRenderOrderConduits(1024, 600, 620, 320)).toBe(false);
    expect(shouldRenderOrderConduits(390, 360, 14, 362)).toBe(false);
    // Stacked layout on wide screen -> hidden.
    expect(shouldRenderOrderConduits(1440, 960, 400, 340)).toBe(false);
    expect(shouldRenderOrderConduits(1440, 960, 974, 0)).toBe(false);
  });

  it('starts order conduits directly at the held coin tentacle tip dot (even when far side)', () => {
    const telemetryStage = { left: 320, top: 120 };
    const liveStageScrolled = { left: 320, top: 80 }; // scrolled up 40px
    const gridRect = { left: 20, top: 40 };
    const fallbackCentre = { x: 600, y: 400 };

    // Near-side tip -> starts at exact projected tip adjusted for live scroll.
    const nearTip = resolveConduitStartPoint(
      { x: 510, y: 270, isFront: true },
      fallbackCentre,
      telemetryStage,
      liveStageScrolled,
      gridRect,
    );
    expect(nearTip).toEqual({ x: 490, y: 190, isFront: true, fromTip: true });

    // Far-side tip -> still starts at tip, flagged isFront=false for dimmer rendering.
    const farTip = resolveConduitStartPoint(
      { x: 480, y: 310, isFront: false },
      fallbackCentre,
      telemetryStage,
      liveStageScrolled,
      gridRect,
    );
    expect(farTip).toEqual({ x: 460, y: 230, isFront: false, fromTip: true });

    // Missing tip telemetry -> falls back cleanly.
    const fallback = resolveConduitStartPoint(
      undefined,
      fallbackCentre,
      telemetryStage,
      liveStageScrolled,
      gridRect,
    );
    expect(fallback.fromTip).toBe(false);
    expect(fallback.x).toBe(580);
    expect(fallback.y).toBe(320);
  });
});
