import { describe, expect, it } from 'vitest';
import type { LiveAutoPosition } from '../types';
import type { DeskData, StarCoin } from './deskData';
import {
  angularDistance,
  buildTorusLinks,
  buildTorusNodes,
  classifyNodeTagKinds,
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
  shouldRenderOrderConduits,
  symbolPoloidalAngle,
  symbolToroidalAngle,
  TORUS_ALIGNED_TOP_MARGIN_MIN_PX,
  TORUS_CAM_DIST_RATIO,
  TORUS_COLORS,
  TORUS_EXIT_MS,
  TORUS_HELD_SPIKE_MIN_PX,
  TORUS_HELIX_MAX_RAD,
  TORUS_HELIX_MIN_RAD,
  TORUS_HIGHLIGHT_BUNDLE_COUNT,
  TORUS_LEGEND,
  TORUS_MINOR_RATIO,
  TORUS_SPIKE_MAX_PX,
  TORUS_SPIKE_MIN_PX,
  TORUS_STRAND_COUNT,
  TORUS_STRAND_FALLBACK_COUNT,
  TORUS_TAG_COLORS,
  TORUS_TAG_LEGEND,
  TORUS_TOP_MARGIN_MIN_PX,
  TORUS_VERTICAL_CENTER_RATIO,
  TORUS_VERTICAL_CENTER_SAFE_RATIO,
  TORUS_VIEW_Y_RAD,
  torusPoint3D,
} from './starMapTorus';

function makeStar(overrides: Partial<StarCoin> = {}): StarCoin {
  return {
    symbol: 'TEST-USDT-SWAP',
    vol_x: 5.0,
    price: 1.0,
    change_24h: 0.0,
    ls: 1.0,
    tp: 1.0,
    funding: 0.0001,
    oi: 1_000_000,
    oi_coins: 1_000_000,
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

  it('generates 2,500 helical poloidal strands converging into the slit hole', () => {
    const a = generateHornStrands();
    const b = generateHornStrands();
    expect(a.length).toBe(TORUS_STRAND_COUNT);
    expect(a[0]).toEqual(b[0]);
    expect(a[a.length - 1]).toEqual(b[b.length - 1]);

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
      expect(hole.ring).toBeCloseTo(innerRingFloor, 5);
      expect(angularDistance(uStart, uEnd)).toBeCloseTo(Math.abs(s.helixAdvance), 5);
      expect(angularDistance(uOuter, uHole)).toBeGreaterThan((6 * Math.PI) / 180);
    }

    const fallback = generateHornStrands(TORUS_STRAND_FALLBACK_COUNT);
    const pre = precomputeHornStrands(fallback, 20, TORUS_MINOR_RATIO);
    expect(pre.segCount).toBe(TORUS_STRAND_FALLBACK_COUNT * 20);
    expect(pre.ringMid.length).toBe(pre.segCount);
    expect(pre.strandU0.length).toBe(pre.segCount);
  });

  it('computes a 32-38 deg tilted 3D horn silhouette with visible vertical slit right of centre', () => {
    const viewYDeg = (TORUS_VIEW_Y_RAD * 180) / Math.PI;
    expect(viewYDeg).toBeGreaterThanOrEqual(32);
    expect(viewYDeg).toBeLessThanOrEqual(38);

    const cam = computeCameraMatrix();
    expect(Math.hypot(cam.m00, cam.m10, cam.m20)).toBeCloseTo(1, 5);
    expect(Math.hypot(cam.m02, cam.m12, cam.m22)).toBeCloseTo(1, 5);

    const sil = computeTorusSilhouette();
    expect(sil.outer.length).toBeGreaterThanOrEqual(80);
    expect(sil.hole.length).toBeGreaterThanOrEqual(48);
    expect(sil.width / sil.height).toBeGreaterThan(0.84);
    expect(sil.width / sil.height).toBeLessThan(0.96);
    expect(sil.holeCenterX).toBeGreaterThan(sil.centerX + 0.2);
    expect(sil.holeWidth).toBeGreaterThan(sil.width * 0.06);
    expect(sil.holeWidth).toBeLessThan(sil.width * 0.11);
    expect(sil.holeHeight).toBeGreaterThan(sil.holeWidth * 1.8);
    expect(sil.holeHeight).toBeGreaterThan(sil.height * 0.13);
    expect(sil.holeHeight).toBeLessThan(sil.height * 0.22);
  });

  it('places vertical centre and aligned layout safely within stage bounds', () => {
    expect(TORUS_VERTICAL_CENTER_RATIO).toBeCloseTo(0.44, 5);
    expect(TORUS_VERTICAL_CENTER_SAFE_RATIO).toBeCloseTo(0.46, 5);
    expect(TORUS_TOP_MARGIN_MIN_PX).toBe(12);
    expect(TORUS_ALIGNED_TOP_MARGIN_MIN_PX).toBe(8);

    const deskCy = resolveTorusVerticalCenter(840, 276);
    expect(deskCy).toBeCloseTo(840 * 0.44, 5);
    const safeCy = resolveTorusVerticalCenter(436, 185);
    expect(safeCy).toBeCloseTo(436 * 0.46, 5);

    const normal = resolveAlignedTorusLayout(900, 120, 3.7, 128, 56);
    expect(normal.aligned).toBe(true);
    expect(normal.discTopY).toBeCloseTo(128, 5);
    expect(normal.majorR).toBeCloseTo(120, 5);
  });

  it('maps activity vol_x to longer clamped tentacle lengths (18-60 px, held >= 36 px)', () => {
    expect(TORUS_SPIKE_MIN_PX).toBe(18);
    expect(TORUS_SPIKE_MAX_PX).toBe(60);
    expect(TORUS_HELD_SPIKE_MIN_PX).toBe(36);
    expect(computeSpikeLengthPx(null, 'flat')).toBe(TORUS_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(0, 'up')).toBe(TORUS_SPIKE_MIN_PX);
    expect(computeSpikeLengthPx(null, 'held')).toBeGreaterThanOrEqual(TORUS_HELD_SPIKE_MIN_PX);
    const sLow = computeSpikeLengthPx(1.5, 'up');
    const sMid = computeSpikeLengthPx(8.0, 'up');
    const sHigh = computeSpikeLengthPx(25.0, 'up');
    expect(sLow).toBeGreaterThan(TORUS_SPIKE_MIN_PX);
    expect(sMid).toBeGreaterThan(sLow);
    expect(sHigh).toBeLessThanOrEqual(TORUS_SPIKE_MAX_PX);
    expect(computeSpikeLengthPx(500, 'held')).toBe(TORUS_SPIKE_MAX_PX);

    const proj = projectTorusPoint(0.2, 0, 120, 120 * TORUS_MINOR_RATIO, 0, 300, 300, undefined, undefined, undefined, 42);
    expect(Math.hypot((proj.tipX ?? proj.x) - proj.x, (proj.tipY ?? proj.y) - proj.y)).toBeGreaterThan(20);
  });

  it('clamps all contract tentacles to the outer half of the tube and keeps held near-side', () => {
    const cam = computeCameraMatrix();
    const majorR = 120;
    const minorR = majorR * TORUS_MINOR_RATIO;
    for (const chg of [0.15, 0.02, 0, -0.02, -0.15, null]) {
      for (const sym of ['BTW-USDT-SWAP', 'EDEN-USDT-SWAP', 'MEME-USDT-SWAP', 'BARD-USDT-SWAP']) {
        const v = symbolPoloidalAngle(sym, chg);
        expect(Math.cos(v)).toBeGreaterThan(0.2);
      }
    }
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
  });

  it('selects the ~30 nearest strands around target toroidal angle u (including 0/2pi wrap)', () => {
    const strands = generateHornStrands(TORUS_STRAND_COUNT);
    const nearSeam = selectHighlightStrandIndices(strands, 0.01, TORUS_HIGHLIGHT_BUNDLE_COUNT);
    expect(nearSeam.indices).toHaveLength(TORUS_HIGHLIGHT_BUNDLE_COUNT);
    expect(nearSeam.halfWidth).toBeGreaterThan(0);
    const pickedU = nearSeam.indices.map(idx => strands[idx].u0);
    expect(pickedU.some(u => u > Math.PI * 1.9)).toBe(true);
    expect(pickedU.some(u => u < 0.1)).toBe(true);
    for (const u of pickedU) {
      expect(angularDistance(u, 0.01)).toBeLessThanOrEqual(nearSeam.halfWidth);
    }
  });

  it('produces stable symbol hashes and distinct poloidal bands by 24h change', () => {
    expect(hashSymbol('BTW-USDT-SWAP')).toBe(hashSymbol('BTW-USDT-SWAP'));
    expect(hashSymbol('BTW-USDT-SWAP')).not.toBe(hashSymbol('EDEN-USDT-SWAP'));

    const u = symbolToroidalAngle('BTW-USDT-SWAP');
    expect(u).toBe(symbolToroidalAngle('BTW-USDT-SWAP'));
    expect(u).toBeGreaterThanOrEqual(0);
    expect(u).toBeLessThan(Math.PI * 2);

    const bands = new Set([
      symbolPoloidalAngle('BTC-USDT-SWAP', 0.12),
      symbolPoloidalAngle('BTC-USDT-SWAP', 0.02),
      symbolPoloidalAngle('BTC-USDT-SWAP', 0),
      symbolPoloidalAngle('BTC-USDT-SWAP', -0.02),
      symbolPoloidalAngle('BTC-USDT-SWAP', -0.12),
    ]);
    expect(bands.size).toBe(5);
  });
});

describe('starMapTorus category mapping, legend, links, and diffing', () => {
  it('classifies contracts strictly by held status and 24h direction with 4 legend items', () => {
    expect(classifyTorusCategory(makeStar({ change_24h: -0.1 }), makePos())).toBe('held');
    expect(classifyTorusCategory(makeStar({ change_24h: 0.05 }), undefined)).toBe('up');
    expect(classifyTorusCategory(makeStar({ change_24h: -0.05 }), undefined)).toBe('down');
    expect(classifyTorusCategory(makeStar({ change_24h: 0.002 }), undefined)).toBe('flat');
    expect(classifyTorusCategory(makeStar({ change_24h: null }), undefined)).toBe('flat');

    const legendLabels = TORUS_LEGEND.map(item => item.label);
    expect(legendLabels).toEqual(['持仓', '上涨', '下跌', '平盘']);
  });

  it('builds nodes and held links including held coins absent from stars', () => {
    const data = {
      stars: [
        makeStar({ symbol: 'BTW-USDT-SWAP', change_24h: 0.12 }),
        makeStar({ symbol: 'EDEN-USDT-SWAP', change_24h: -0.08 }),
      ],
      extra_coins: {},
    } as unknown as DeskData;
    const positions = [
      makePos({ symbol: 'BTW-USDT-SWAP', side: 'long' }),
      makePos({ id: 2, symbol: 'NEW-USDT-SWAP', side: 'short' }),
    ];

    const nodes = buildTorusNodes(data, positions);
    expect(nodes.find(n => n.symbol === 'NEW-USDT-SWAP')?.category).toBe('held');
    expect(nodes.find(n => n.symbol === 'NEW-USDT-SWAP')?.ringColor).toBe(TORUS_COLORS.down);
    expect(nodes.find(n => n.symbol === 'BTW-USDT-SWAP')?.ringColor).toBe(TORUS_COLORS.up);
    expect(nodes.find(n => n.symbol === 'EDEN-USDT-SWAP')?.category).toBe('down');

    const links = buildTorusLinks(data, positions);
    expect(links).toHaveLength(2);
    expect(links[0].label).toBe('持仓 BTW 多');
    expect(links[1].label).toBe('持仓 NEW 空');
  });

  it('diffs added and removed held links with enter/steady/exit animation states', () => {
    const posA = makePos({ id: 1, symbol: 'A-USDT-SWAP', side: 'long' });
    const posB = makePos({ id: 2, symbol: 'B-USDT-SWAP', side: 'short' });
    const posC = makePos({ id: 3, symbol: 'C-USDT-SWAP', side: 'long' });

    const list1 = buildTorusLinks(undefined, [posA, posB]);
    const s0 = diffTorusLinks([], list1, 1000, true);
    expect(s0.map(s => [s.key, s.mode])).toEqual([
      ['held:A-USDT-SWAP:long', 'steady'],
      ['held:B-USDT-SWAP:short', 'steady'],
    ]);

    const list2 = buildTorusLinks(undefined, [posA, posC]);
    const s1 = diffTorusLinks(s0, list2, 2000, false);
    expect(s1.find(s => s.key === 'held:A-USDT-SWAP:long')?.mode).toBe('steady');
    expect(s1.find(s => s.key === 'held:C-USDT-SWAP:long')?.mode).toBe('enter');
    expect(s1.find(s => s.key === 'held:B-USDT-SWAP:short')?.mode).toBe('exit');

    const s2 = diffTorusLinks(s1, list2, 2000 + TORUS_EXIT_MS + 10, false);
    expect(s2.find(s => s.key === 'held:B-USDT-SWAP:short')).toBeUndefined();
    const s3 = diffTorusLinks(s1, [list1[0], list1[1]], 2200, false);
    expect(s3.find(s => s.key === 'held:B-USDT-SWAP:short')?.mode).toBe('enter');
  });

  it('hit-tests closest projected nodes within hit radius and favours front/held nodes', () => {
    const nodes = buildTorusNodes(
      { stars: [makeStar({ symbol: 'OTHER-USDT-SWAP' }), makeStar({ symbol: 'BTW-USDT-SWAP' })] } as unknown as DeskData,
      [makePos({ symbol: 'BTW-USDT-SWAP', side: 'long' })],
    );
    const otherNode = nodes.find(n => n.symbol === 'OTHER-USDT-SWAP')!;
    const heldNode = nodes.find(n => n.symbol === 'BTW-USDT-SWAP')!;
    const projected = [
      {
        node: otherNode,
        proj: { x: 100, y: 100, z: -20, scale: 0.9, depthNorm: 0.3, facing: -0.5, isFront: false },
      },
      {
        node: heldNode,
        proj: { x: 102, y: 100, z: 40, scale: 1.1, depthNorm: 0.8, facing: 0.8, isFront: true },
      },
    ];
    expect(hitTestTorusNodes(101, 100, projected, 12)?.symbol).toBe('BTW-USDT-SWAP');
    expect(hitTestTorusNodes(200, 200, projected, 12)).toBeNull();
  });

  it('schedules sequential order-conduit pulses and gates them to wide desktop layouts', () => {
    expect(CONDUIT_PULSE_INTERVAL_MS).toBe(5000);
    expect(CONDUIT_PULSE_DURATION_MS).toBe(1200);
    expect(CONDUIT_PULSE_FADE_MS).toBe(400);
    expect(CONDUIT_MIN_VIEWPORT_PX).toBe(1100);

    expect(computeConduitPulseSchedule(0, 600)).toEqual({
      activeIndex: -1,
      progress: 0,
      intensity: 0,
      drawFraction: 0,
      lineAlpha: 0,
    });
    const mid = computeConduitPulseSchedule(2, 600);
    expect(mid.activeIndex).toBe(0);
    expect(mid.progress).toBeCloseTo(0.5, 5);
    expect(mid.intensity).toBeCloseTo(1, 5);
    expect(computeConduitPulseSchedule(2, 1600).activeIndex).toBe(-1);
    expect(computeConduitPulseSchedule(2, 5000).activeIndex).toBe(1);

    expect(shouldRenderOrderConduits(1440, 960, 974, 340)).toBe(true);
    expect(shouldRenderOrderConduits(1099, 720, 734, 300)).toBe(false);
    expect(shouldRenderOrderConduits(1440, 960, 400, 340)).toBe(false);

    const tip = resolveConduitStartPoint(
      { x: 510, y: 270, isFront: true },
      { x: 600, y: 400 },
      { left: 320, top: 120 },
      { left: 320, top: 80 },
      { left: 20, top: 40 },
    );
    expect(tip).toEqual({ x: 490, y: 190, isFront: true, fromTip: true });
  });

  it('classifies coin state tags and assigns distinct marker rings on torus nodes', () => {
    expect(classifyNodeTagKinds(undefined)).toEqual([]);
    expect(classifyNodeTagKinds(['cycle:起涨'])).toEqual(['cycle']);
    expect(classifyNodeTagKinds(['cycle:主升', 'r3', 'r2', 'r1'])).toEqual(['r1', 'r2', 'r3', 'cycle']);
    expect(TORUS_TAG_LEGEND.map(item => item.key)).toEqual(['cycle', 'r1', 'r2', 'r3']);

    const nodes = buildTorusNodes(
      {
        stars: [
          makeStar({ symbol: 'R1COIN-USDT-SWAP', tags: ['cycle:主升', 'r1'] }),
          makeStar({ symbol: 'R2COIN-USDT-SWAP', tags: ['r2'] }),
          makeStar({ symbol: 'R3COIN-USDT-SWAP', tags: ['r3'] }),
          makeStar({ symbol: 'CYC-USDT-SWAP', tags: ['cycle:见顶'] }),
          makeStar({ symbol: 'PLAIN-USDT-SWAP', tags: [] }),
        ],
      } as unknown as DeskData,
      [],
    );
    const r1 = nodes.find(n => n.symbol === 'R1COIN-USDT-SWAP')!;
    const r2 = nodes.find(n => n.symbol === 'R2COIN-USDT-SWAP')!;
    const r3 = nodes.find(n => n.symbol === 'R3COIN-USDT-SWAP')!;
    const cyc = nodes.find(n => n.symbol === 'CYC-USDT-SWAP')!;
    const plain = nodes.find(n => n.symbol === 'PLAIN-USDT-SWAP')!;
    expect(r1.tagKinds).toEqual(['r1', 'cycle']);
    expect(r1.tagRingColor).toBe(TORUS_TAG_COLORS.r1);
    expect(r3.tagKinds).toEqual(['r3']);
    expect(r3.tagRingColor).toBe(TORUS_TAG_COLORS.r3);
    expect(r2.tagKinds).toEqual(['r2']);
    expect(r2.tagRingColor).toBe(TORUS_TAG_COLORS.r2);
    expect(cyc.tagKinds).toEqual(['cycle']);
    expect(cyc.tagRingColor).toBe(TORUS_TAG_COLORS.cycle);
    expect(plain.tagKinds).toEqual([]);
    expect(plain.tagRingColor).toBeUndefined();
  });
});
