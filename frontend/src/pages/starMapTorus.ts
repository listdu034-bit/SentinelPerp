import type { LiveAutoPosition, PickDirection, PickSlotItem } from '../types';
import type { LivePhaseKey } from '../signal/phase';
import { coin, type DeskData, type StarCoin } from './deskData';

export const TORUS_MINOR_RATIO = 0.695;
export const TORUS_TILT_X_RAD = (5 * Math.PI) / 180;
export const TORUS_VIEW_Y_RAD = (35 * Math.PI) / 180;
export const TORUS_VIEW_Z_RAD = (-4 * Math.PI) / 180;
export const TORUS_CAM_DIST_RATIO = 3.2;
export const TORUS_OUTER_MAX_POLOIDAL_RAD = 0.42 * Math.PI;
export const TORUS_REV_MS = 120_000;
export const TORUS_WOBBLE_MS = 24_000;
export const TORUS_WOBBLE_RAD = (2.0 * Math.PI) / 180;
export const TORUS_FROZEN_YAW_RAD = (35 * Math.PI) / 180;
export const TORUS_STRAND_COUNT = 2500;
export const TORUS_STRAND_FALLBACK_COUNT = 900;
export const TORUS_HELIX_MIN_RAD = (25 * Math.PI) / 180;
export const TORUS_HELIX_MAX_RAD = (60 * Math.PI) / 180;
export const TORUS_HIGHLIGHT_BUNDLE_COUNT = 30;
export const TORUS_STRAND_COLOR = '#D9D6F5';
export const TORUS_HIGHLIGHT_COLOR = '#FF4F9A';
export const TORUS_SPIKE_MIN_PX = 18;
export const TORUS_SPIKE_MAX_PX = 60;
export const TORUS_CANDIDATE_SPIKE_MIN_PX = 36;
export const TORUS_VERTICAL_CENTER_RATIO = 0.44;
export const TORUS_VERTICAL_CENTER_SAFE_RATIO = 0.46;
export const TORUS_TOP_MARGIN_MIN_PX = 12;
export const TORUS_ALIGNED_TOP_MARGIN_MIN_PX = 8;
export const TORUS_ENTER_MS = 900;
export const TORUS_PULSE_MS = 1800;
export const TORUS_EXIT_MS = 600;
export const CONDUIT_PULSE_INTERVAL_MS = 5000;
export const CONDUIT_PULSE_DURATION_MS = 1200;
export const CONDUIT_PULSE_FADE_MS = 400;
export const CONDUIT_MIN_VIEWPORT_PX = 1100;
export const TORUS_MAX_POOL_LINKS = 15;
export const TORUS_HIT_RADIUS_PX = 12;

export type TorusCategory =
  | 'held'
  | 'pool_long'
  | 'pool_short'
  | 'top_signal'
  | 'avoid'
  | 'other';

export const TORUS_COLORS: Record<TorusCategory, string> = {
  held: '#E8F1F8',
  pool_long: '#39FF88',
  pool_short: '#FF3B6B',
  top_signal: '#FFB020',
  avoid: '#B794F6',
  other: '#B9BCC9',
};

export interface TorusLegendItem {
  key: TorusCategory;
  label: string;
  color: string;
}

export const TORUS_LEGEND: readonly TorusLegendItem[] = [
  { key: 'held', label: '持仓', color: TORUS_COLORS.held },
  { key: 'pool_long', label: '候选·做多', color: TORUS_COLORS.pool_long },
  { key: 'pool_short', label: '候选·做空', color: TORUS_COLORS.pool_short },
  { key: 'top_signal', label: '见顶信号', color: TORUS_COLORS.top_signal },
  { key: 'avoid', label: '别碰', color: TORUS_COLORS.avoid },
  { key: 'other', label: '其他', color: TORUS_COLORS.other },
];

export interface TorusPoint3D {
  x: number;
  y: number;
  z: number;
  nx: number;
  ny: number;
  nz: number;
}

export interface TorusProjected {
  x: number;
  y: number;
  z: number;
  scale: number;
  depthNorm: number; // 0 (far back) -> 1 (closest front)
  facing: number; // surface normal dot view (+1 facing viewer, -1 facing away)
  isFront: boolean;
  tipX?: number;
  tipY?: number;
}

export interface HornStrand {
  u0: number;
  helixAdvance: number; // +-25..60 deg toroidal advance over one full 2pi poloidal loop (~70/30 sign mix)
  waveAmp: number;
  waveFreq: number;
  wavePhase: number;
  loft: number;
  tone: number; // 0..1 subtle per-strand brightness variation
}

export interface PrecomputedHornStrands {
  segCount: number;
  x1: Float32Array;
  y1: Float32Array;
  z1: Float32Array;
  nx1: Float32Array;
  ny1: Float32Array;
  nz1: Float32Array;
  x2: Float32Array;
  y2: Float32Array;
  z2: Float32Array;
  nx2: Float32Array;
  ny2: Float32Array;
  nz2: Float32Array;
  ringMid: Float32Array;
  strandU0: Float32Array;
  tone: Float32Array;
}

export interface HighlightBundleSelection {
  indices: number[];
  halfWidth: number;
}

export interface FibreSegment {
  u1: number;
  v1: number;
  u2: number;
  v2: number;
  kind: 'toroidal' | 'poloidal';
  tone: number; // 0..1 subtle per-strand brightness variation
}

export interface CameraMatrix {
  m00: number;
  m01: number;
  m02: number;
  m10: number;
  m11: number;
  m12: number;
  m20: number;
  m21: number;
  m22: number;
}

export interface PrecomputedFibres {
  count: number;
  cosU1: Float32Array;
  sinU1: Float32Array;
  cosV1: Float32Array;
  sinV1: Float32Array;
  ring1: Float32Array;
  z01: Float32Array;
  cosU2: Float32Array;
  sinU2: Float32Array;
  cosV2: Float32Array;
  sinV2: Float32Array;
  ring2: Float32Array;
  z02: Float32Array;
  tone: Float32Array;
}

export interface TorusSilhouette {
  outer: ReadonlyArray<{ x: number; y: number }>;
  hole: ReadonlyArray<{ x: number; y: number }>;
  centerX: number;
  centerY: number;
  width: number;
  height: number;
  holeCenterX: number;
  holeCenterY: number;
  holeWidth: number;
  holeHeight: number;
}

export interface TorusNode {
  symbol: string;
  coin: string;
  star?: StarCoin;
  phase: LivePhaseKey;
  u: number;
  v: number;
  category: TorusCategory;
  color: string;
  ringColor?: string;
  radius: number;
  heldSide?: PickDirection;
  poolSlot?: PickSlotItem;
}

export interface TorusLinkItem {
  key: string;
  symbol: string;
  coin: string;
  direction: PickDirection;
  isHeld: boolean;
  ruleTag: string;
  color: string;
  ringColor?: string;
  label: string;
  rank: number;
  jevVisible: boolean;
  star?: StarCoin;
}

export interface LinkAnimState {
  key: string;
  item: TorusLinkItem;
  mode: 'enter' | 'steady' | 'exit';
  startedAt: number;
}

export interface ConduitPulseState {
  /** Zero-based index of the single order conduit currently pulsing or fading, or -1 when idle. */
  activeIndex: number;
  /** Normalized travel progress in [0, 1] from tentacle tip (0) to order card (1). */
  progress: number;
  /** Smooth bell envelope intensity in [0, 1] for the travelling glow during the ~1.2 s draw-on phase (0 during fade/idle). */
  intensity: number;
  /** Fraction of the conduit line currently drawn from tip (0) to card (1). */
  drawFraction: number;
  /** Overall conduit line visibility alpha multiplier in [0, 1] (strictly 0 outside the pulse+fade window). */
  lineAlpha: number;
}

export interface AlignedTorusLayout {
  majorR: number;
  discTopY: number;
  visCy: number;
  tentacleScale: number;
  aligned: boolean;
}

export interface DepthCue {
  /** Smoothly ramped strand alpha: ~0.05 far -> ~0.40 near. */
  strandAlpha: number;
  /** Smoothly ramped strand width (CSS px): 0.6 far -> 1.2 near. */
  strandWidth: number;
  /** Depth-scaled tip dot multiplier: 0.6 far -> 1.4 near. */
  dotScale: number;
  /** Depth-scaled spike/dot alpha multiplier: 0.25 far -> 1.0 near. */
  spikeAlpha: number;
}

export interface ConduitStartPoint {
  x: number;
  y: number;
  isFront: boolean;
  fromTip: boolean;
}

/** Deterministic FNV-1a 32-bit hash -> unsigned 32-bit integer. */
export function hashSymbol(symbol: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < symbol.length; i++) {
    h ^= symbol.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

/** Stable toroidal angle u in [0, 2π) from symbol hash. */
export function symbolToroidalAngle(symbol: string): number {
  return (hashSymbol(symbol) / 0x100000000) * Math.PI * 2;
}

const PHASE_BAND_INDEX: Record<LivePhaseKey, number> = {
  launch: 0,
  rally: 1,
  pullback: 2,
  decline: 3,
  range: 4,
  ended: 4,
  unknown: 4,
};

/**
 * Stable poloidal angle v grouped by live phase band strictly inside the outer
 * half of the horn tube ([-0.40π, +0.40π], cos(v) >= 0.30, normalized to [0, 2π))
 * so nodes never sit inside or near the inner throat and tentacles always point
 * outward beyond the rim or across the face.
 */
export function symbolPoloidalAngle(symbol: string, phase: LivePhaseKey): number {
  const band = PHASE_BAND_INDEX[phase] ?? 4;
  const bandCenters = [-0.3, -0.15, 0.15, 0.3, 0.0];
  const bandHalf = 0.1 * Math.PI;
  const center = bandCenters[band] * Math.PI;
  const frac = (hashSymbol(`${symbol}:v`) / 0x100000000) - 0.5;
  const clamped = Math.max(
    -TORUS_OUTER_MAX_POLOIDAL_RAD,
    Math.min(TORUS_OUTER_MAX_POLOIDAL_RAD, center + frac * 2 * bandHalf),
  );
  return ((clamped % (Math.PI * 2)) + Math.PI * 2) % (Math.PI * 2);
}

/** Shortest circular angular distance in [0, π]. */
export function angularDistance(a: number, b: number): number {
  return Math.abs(Math.atan2(Math.sin(a - b), Math.cos(a - b)));
}

/** Smooth perspective depth cue ("near big/solid, far small/faint") for strands, spikes, and tip dots. */
export function computeDepthCue(depthNorm: number): DepthCue {
  const d = Math.max(0, Math.min(1, Number.isFinite(depthNorm) ? depthNorm : 0.5));
  const s = d * d * (3 - 2 * d);
  return {
    strandAlpha: 0.05 + 0.35 * s,
    strandWidth: 0.6 + 0.6 * s,
    dotScale: 0.6 + 0.8 * s,
    spikeAlpha: 0.25 + 0.75 * s,
  };
}

/** Map contract activity (vol_x) to outward tentacle length clamped to [18, 60] px (>= 36 px for candidates/held). */
export function computeSpikeLengthPx(
  volX: number | null | undefined,
  category: TorusCategory = 'other',
): number {
  const v = volX != null && Number.isFinite(volX) && volX > 0 ? volX : 0;
  const norm = Math.min(1, Math.log1p(v) / Math.log1p(25));
  const base = TORUS_SPIKE_MIN_PX + norm * (TORUS_SPIKE_MAX_PX - TORUS_SPIKE_MIN_PX);
  const minFloor =
    category === 'held' || category === 'pool_long' || category === 'pool_short'
      ? TORUS_CANDIDATE_SPIKE_MIN_PX
      : TORUS_SPIKE_MIN_PX;
  const boost =
    category === 'held'
      ? 8
      : category === 'pool_long' || category === 'pool_short'
        ? 5
        : 0;
  return Math.max(minFloor, Math.min(TORUS_SPIKE_MAX_PX, base + boost));
}

/**
 * Place the torus visual vertical centre at ~44% of stage height (slightly above
 * centre). If the topmost tentacle + tip dot would come within `minTopMarginPx`
 * (12 px) of the top edge, step down to 46% (or just enough up to 50% to preserve
 * the 12 px top margin without clipping).
 */
export function resolveTorusVerticalCenter(
  stageHeight: number,
  topExtentAboveCenterPx: number,
  minTopMarginPx = TORUS_TOP_MARGIN_MIN_PX,
): number {
  const preferred = stageHeight * TORUS_VERTICAL_CENTER_RATIO;
  if (preferred - topExtentAboveCenterPx >= minTopMarginPx) {
    return preferred;
  }
  const safe = stageHeight * TORUS_VERTICAL_CENTER_SAFE_RATIO;
  const needed = topExtentAboveCenterPx + minTopMarginPx;
  return Math.min(stageHeight * 0.5, Math.max(safe, needed));
}

/**
 * Align the TOP of the torus silhouette (disc outline, not tentacles) with
 * `targetDiscTopY` (top edge of the 2nd order slot card relative to stage top)
 * on wide layouts. Keeps at least `minTopMarginPx` (8 px) above the topmost
 * tentacle + tip dot; if top tentacles would clip or the disc would overflow
 * the stage bottom, shrinks the disc slightly rather than misaligning.
 */
export function resolveAlignedTorusLayout(
  stageHeight: number,
  baseMajorR: number,
  silhouetteHeight: number,
  targetDiscTopY: number,
  topTentacleOverhangPx: number,
  bottomTentacleOverhangPx = 64,
  minTopMarginPx = TORUS_ALIGNED_TOP_MARGIN_MIN_PX,
): AlignedTorusLayout {
  const safeSilH = Math.max(0.1, silhouetteHeight);
  let majorR = baseMajorR;
  let tentacleScale = 1;
  let discTopY = targetDiscTopY;

  // 1) Fit bottom of disc + bottom tentacles inside stage by shrinking majorR while keeping discTopY aligned.
  const availForDiscBottom = stageHeight - discTopY - bottomTentacleOverhangPx - minTopMarginPx;
  if (availForDiscBottom > 120 && majorR * safeSilH > availForDiscBottom) {
    majorR = Math.max(baseMajorR * 0.65, availForDiscBottom / safeSilH);
  }

  // 2) Keep >= minTopMarginPx above topmost tentacle + tip dot; shrink disc slightly before misaligning.
  const availAboveDisc = discTopY - minTopMarginPx;
  if (topTentacleOverhangPx > 0 && availAboveDisc < topTentacleOverhangPx) {
    if (availAboveDisc >= topTentacleOverhangPx * 0.55) {
      const shrink = Math.max(0.65, availAboveDisc / topTentacleOverhangPx);
      majorR = Math.min(majorR, baseMajorR * shrink);
      tentacleScale = shrink;
    } else {
      const shrink = 0.65;
      majorR = Math.min(majorR, baseMajorR * shrink);
      tentacleScale = shrink;
      discTopY = Math.max(discTopY, minTopMarginPx + topTentacleOverhangPx * shrink);
    }
  }

  const visCy = discTopY + majorR * safeSilH * 0.5;
  return { majorR, discTopY, visCy, tentacleScale, aligned: true };
}

/** Precompute combined 3x3 rotation matrix (tiltX -> viewY -> viewZ). */
export function computeCameraMatrix(
  tiltX = TORUS_TILT_X_RAD,
  viewY = TORUS_VIEW_Y_RAD,
  viewZ = TORUS_VIEW_Z_RAD,
): CameraMatrix {
  const cx = Math.cos(tiltX);
  const sx = Math.sin(tiltX);
  const cy = Math.cos(viewY);
  const sy = Math.sin(viewY);
  const cz = Math.cos(viewZ);
  const sz = Math.sin(viewZ);
  return {
    m00: cy * cz,
    m01: sx * sy * cz - cx * sz,
    m02: cx * sy * cz + sx * sz,
    m10: cy * sz,
    m11: sx * sy * sz + cx * cz,
    m12: cx * sy * sz - sx * cz,
    m20: -sy,
    m21: sx * cy,
    m22: cx * cy,
  };
}

/** Compute 3D torus surface point & unit normal before camera tilt, spun by yaw around ring axis. */
export function torusPoint3D(
  u: number,
  v: number,
  majorR: number,
  minorR: number,
  yaw: number,
  tiltX = TORUS_TILT_X_RAD,
  viewY = TORUS_VIEW_Y_RAD,
  viewZ = TORUS_VIEW_Z_RAD,
): TorusPoint3D {
  const uu = u + yaw;
  const cosU = Math.cos(uu);
  const sinU = Math.sin(uu);
  const cosV = Math.cos(v);
  const sinV = Math.sin(v);

  const ring = majorR + minorR * cosV;
  const x0 = ring * cosU;
  const y0 = ring * sinU;
  const z0 = minorR * sinV;

  const nx0 = cosV * cosU;
  const ny0 = cosV * sinU;
  const nz0 = sinV;

  const m = computeCameraMatrix(tiltX, viewY, viewZ);
  return {
    x: m.m00 * x0 + m.m01 * y0 + m.m02 * z0,
    y: m.m10 * x0 + m.m11 * y0 + m.m12 * z0,
    z: m.m20 * x0 + m.m21 * y0 + m.m22 * z0,
    nx: m.m00 * nx0 + m.m01 * ny0 + m.m02 * nz0,
    ny: m.m10 * nx0 + m.m11 * ny0 + m.m12 * nz0,
    nz: m.m20 * nx0 + m.m21 * ny0 + m.m22 * nz0,
  };
}

/** Project a 3D torus surface point onto 2D canvas coordinates, plus optional outward spike tip. */
export function projectTorusPoint(
  u: number,
  v: number,
  majorR: number,
  minorR: number,
  yaw: number,
  centerX: number,
  centerY: number,
  tiltX = TORUS_TILT_X_RAD,
  viewY = TORUS_VIEW_Y_RAD,
  viewZ = TORUS_VIEW_Z_RAD,
  spikeLenPx = 0,
): TorusProjected {
  const pt = torusPoint3D(u, v, majorR, minorR, yaw, tiltX, viewY, viewZ);
  const camDist = majorR * TORUS_CAM_DIST_RATIO;
  const denom = Math.max(majorR * 0.6, camDist - pt.z);
  const scale = camDist / denom;
  const maxExtent = majorR + minorR;
  const depthNorm = Math.max(0, Math.min(1, (pt.z + maxExtent) / (2 * maxExtent)));
  const x = centerX + pt.x * scale;
  const y = centerY - pt.y * scale;

  let tipX = x;
  let tipY = y;
  if (spikeLenPx > 0) {
    const eps = Math.max(1, majorR * 0.08);
    const qx = pt.x + pt.nx * eps;
    const qy = pt.y + pt.ny * eps;
    const qz = pt.z + pt.nz * eps;
    const qScale = camDist / Math.max(majorR * 0.6, camDist - qz);
    const sx = centerX + qx * qScale;
    const sy = centerY - qy * qScale;
    const dx = sx - x;
    const dy = sy - y;
    const d2 = Math.hypot(dx, dy);
    const radialSin = Math.hypot(pt.nx, pt.ny);
    const depthScale = 0.72 + 0.42 * depthNorm;
    const effLen = spikeLenPx * depthScale * (0.46 + 0.54 * radialSin);
    if (d2 > 1e-4) {
      tipX = x + (dx / d2) * effLen;
      tipY = y + (dy / d2) * effLen;
    } else {
      const rx = x - centerX;
      const ry = y - centerY;
      const rLen = Math.hypot(rx, ry) || 1;
      tipX = x + (rx / rLen) * effLen;
      tipY = y + (ry / rLen) * effLen;
    }
  }

  return {
    x,
    y,
    z: pt.z,
    scale,
    depthNorm,
    facing: pt.nz,
    isFront: pt.nz > -0.05,
    tipX,
    tipY,
  };
}

/**
 * Compute exact unit-scale (majorR = 1) outer silhouette and inner hole polygons
 * for the camera orientation. Because spinning a torus around its ring axis is
 * rotationally symmetric, this contour is invariant across yaw frames.
 */
export function computeTorusSilhouette(
  minorRatio = TORUS_MINOR_RATIO,
  tiltX = TORUS_TILT_X_RAD,
  viewY = TORUS_VIEW_Y_RAD,
  viewZ = TORUS_VIEW_Z_RAD,
): TorusSilhouette {
  const m = computeCameraMatrix(tiltX, viewY, viewZ);
  const cam = TORUS_CAM_DIST_RATIO;
  const uSteps = 180;
  const vSteps = 90;
  const xs = new Float32Array(uSteps * vSteps);
  const ys = new Float32Array(uSteps * vSteps);

  let minX = Infinity;
  let maxX = -Infinity;
  let minY = Infinity;
  let maxY = -Infinity;
  let idx = 0;

  for (let iu = 0; iu < uSteps; iu++) {
    const u = (iu / uSteps) * Math.PI * 2;
    const cu = Math.cos(u);
    const su = Math.sin(u);
    for (let iv = 0; iv < vSteps; iv++) {
      const v = (iv / vSteps) * Math.PI * 2;
      const cv = Math.cos(v);
      const sv = Math.sin(v);
      const ring = 1 + minorRatio * cv;
      const x0 = ring * cu;
      const y0 = ring * su;
      const z0 = minorRatio * sv;
      const x3 = m.m00 * x0 + m.m01 * y0 + m.m02 * z0;
      const y3 = m.m10 * x0 + m.m11 * y0 + m.m12 * z0;
      const z3 = m.m20 * x0 + m.m21 * y0 + m.m22 * z0;
      const sc = cam / (cam - z3);
      const px = x3 * sc;
      const py = -y3 * sc;
      xs[idx] = px;
      ys[idx] = py;
      idx++;
      if (px < minX) minX = px;
      if (px > maxX) maxX = px;
      if (py < minY) minY = py;
      if (py > maxY) maxY = py;
    }
  }

  const centerX = (minX + maxX) * 0.5;
  const centerY = (minY + maxY) * 0.5;

  const outerBins = 96;
  const outerBestR2 = new Float64Array(outerBins).fill(-1);
  const outerX = new Float64Array(outerBins);
  const outerY = new Float64Array(outerBins);

  const holeBins = 64;
  const holeBestR2 = new Float64Array(holeBins).fill(Infinity);
  const holeX = new Float64Array(holeBins);
  const holeY = new Float64Array(holeBins);

  const invTwoPi = 1 / (Math.PI * 2);
  for (let i = 0; i < idx; i++) {
    const px = xs[i];
    const py = ys[i];

    const dxo = px - centerX;
    const dyo = py - centerY;
    const angO = Math.atan2(dyo, dxo);
    const bo = Math.floor(((angO + Math.PI) * invTwoPi) * outerBins) % outerBins;
    const r2o = dxo * dxo + dyo * dyo;
    if (r2o > outerBestR2[bo]) {
      outerBestR2[bo] = r2o;
      outerX[bo] = px;
      outerY[bo] = py;
    }

    const angH = Math.atan2(py, px);
    const bh = Math.floor(((angH + Math.PI) * invTwoPi) * holeBins) % holeBins;
    const r2h = px * px + py * py;
    if (r2h < holeBestR2[bh]) {
      holeBestR2[bh] = r2h;
      holeX[bh] = px;
      holeY[bh] = py;
    }
  }

  const outer: Array<{ x: number; y: number }> = [];
  for (let b = 0; b < outerBins; b++) {
    if (outerBestR2[b] >= 0) outer.push({ x: outerX[b], y: outerY[b] });
  }

  const hole: Array<{ x: number; y: number }> = [];
  let hMinX = Infinity;
  let hMaxX = -Infinity;
  let hMinY = Infinity;
  let hMaxY = -Infinity;
  for (let b = 0; b < holeBins; b++) {
    if (Number.isFinite(holeBestR2[b])) {
      const hx = holeX[b];
      const hy = holeY[b];
      hole.push({ x: hx, y: hy });
      if (hx < hMinX) hMinX = hx;
      if (hx > hMaxX) hMaxX = hx;
      if (hy < hMinY) hMinY = hy;
      if (hy > hMaxY) hMaxY = hy;
    }
  }

  return {
    outer,
    hole,
    centerX,
    centerY,
    width: maxX - minX,
    height: maxY - minY,
    holeCenterX: Number.isFinite(hMinX) ? (hMinX + hMaxX) * 0.5 : 0,
    holeCenterY: Number.isFinite(hMinY) ? (hMinY + hMaxY) * 0.5 : 0,
    holeWidth: Number.isFinite(hMinX) ? hMaxX - hMinX : 0,
    holeHeight: Number.isFinite(hMinY) ? hMaxY - hMinY : 0,
  };
}

/** Seeded Mulberry32 PRNG for deterministic woven fibre geometry. */
function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/**
 * Ensure a contract (especially candidates/held) sits strictly on the outer half of
 * the tube (cos(v) > 0, normal pointing away from the torus axis, never inside or
 * near the throat) AND on the visible near side at the exact same toroidal angle `u`.
 */
export function resolveNearSidePoloidalAngle(
  u: number,
  v: number,
  yaw: number,
  camera: CameraMatrix,
  minFacing = 0.14,
  targetFacing = 0.24,
): number {
  const maxOuter = TORUS_OUTER_MAX_POLOIDAL_RAD;
  const vSigned = Math.atan2(Math.sin(v), Math.cos(v));
  const vOuter = Math.max(-maxOuter, Math.min(maxOuter, vSigned));

  const uu = u + yaw;
  const a = camera.m20 * Math.cos(uu) + camera.m21 * Math.sin(uu);
  const b = camera.m22;
  if (a * Math.cos(vOuter) + b * Math.sin(vOuter) >= minFacing) {
    return ((vOuter % (Math.PI * 2)) + Math.PI * 2) % (Math.PI * 2);
  }

  const amp = Math.hypot(a, b);
  if (amp < 1e-5) {
    return ((vOuter % (Math.PI * 2)) + Math.PI * 2) % (Math.PI * 2);
  }
  const vMax = Math.atan2(b, a);
  const maxDelta = Math.acos(Math.min(0.95, targetFacing / amp));

  // Intersect the near-side arc around vMax with the outer-half domain [-maxOuter, +maxOuter].
  let best = vOuter;
  let found = false;
  let bestDist = Infinity;
  for (const shift of [0, -Math.PI * 2, Math.PI * 2]) {
    const lo = Math.max(-maxOuter, vMax + shift - maxDelta);
    const hi = Math.min(maxOuter, vMax + shift + maxDelta);
    if (lo <= hi) {
      const cand = Math.max(lo, Math.min(hi, vOuter));
      const d = Math.abs(cand - vOuter);
      if (d < bestDist) {
        bestDist = d;
        best = cand;
        found = true;
      }
    }
  }
  if (!found) {
    const fLo = a * Math.cos(-maxOuter) + b * Math.sin(-maxOuter);
    const fHi = a * Math.cos(maxOuter) + b * Math.sin(maxOuter);
    best = fHi >= fLo ? maxOuter : -maxOuter;
  }
  return ((best % (Math.PI * 2)) + Math.PI * 2) % (Math.PI * 2);
}

/**
 * Generate deterministic helical poloidal strands for the 3D horn torus:
 * each strand wraps once around the tube (poloidal -pi/2 .. +3pi/2, seam tucked on
 * the dim far back) while advancing in toroidal angle by 25-60 deg (random per
 * strand, mixed ~70/30 in both directions) plus slight waviness so strands form
 * sweeping crossing arcs converging into the slit-shaped hole.
 */
export function generateHornStrands(count = TORUS_STRAND_COUNT): HornStrand[] {
  const rand = mulberry32(0x48a70f29);
  const strands: HornStrand[] = [];
  const helixSpan = TORUS_HELIX_MAX_RAD - TORUS_HELIX_MIN_RAD;
  for (let i = 0; i < count; i++) {
    const baseU = (i / count) * Math.PI * 2;
    const jitterU = (rand() - 0.5) * ((Math.PI * 2) / count) * 1.4;
    const u0 = ((baseU + jitterU) % (Math.PI * 2) + Math.PI * 2) % (Math.PI * 2);
    const mag = TORUS_HELIX_MIN_RAD + rand() * helixSpan;
    const dir = rand() < 0.7 ? 1 : -1;
    const helixAdvance = dir * mag;
    const waveAmp = 0.025 + rand() * 0.07;
    const waveFreq = 2 + Math.floor(rand() * 3);
    const wavePhase = rand() * Math.PI * 2;
    const loft = (rand() * 2 - 1) * 0.035;
    const tone = rand();
    strands.push({ u0, helixAdvance, waveAmp, waveFreq, wavePhase, loft, tone });
  }
  return strands;
}

/**
 * Evaluate a unit-scale (majorR = 1) 3D surface point & normal along a helical horn
 * strand at poloidal angle `v` (canonical range [-pi/2, +3pi/2] so the open seam
 * hides on the far back while the outer rim, front dome, and slit hole are seamless).
 * At the inner throat (v = pi, cos(v) = -1), loft vanishes so no strand crosses the opening.
 */
export function evalHornStrandPoint(
  strand: HornStrand,
  v: number,
  minorRatio = TORUS_MINOR_RATIO,
): TorusPoint3D & { ring: number } {
  const cosV = Math.cos(v);
  const sinV = Math.sin(v);
  // t in [0, 1] over [-pi/2, +3pi/2]; t = 0.5 on the front crown (v = +pi/2).
  const t = (v + Math.PI * 0.5) / (Math.PI * 2);
  const outerWeight = 0.3 + 0.7 * (0.5 * (1 + cosV));
  const u =
    strand.u0
    + strand.helixAdvance * (t - 0.5)
    + Math.sin(v * strand.waveFreq + strand.wavePhase) * strand.waveAmp * outerWeight;
  const cosU = Math.cos(u);
  const sinU = Math.sin(u);
  const r = minorRatio + strand.loft * (0.5 * (1 + cosV));
  const ring = Math.max(0.03, 1 + r * cosV);
  return {
    x: ring * cosU,
    y: ring * sinU,
    z: r * sinV,
    nx: cosV * cosU,
    ny: cosV * sinU,
    nz: sinV,
    ring,
  };
}

/**
 * Precompute static 3D helical horn-strand line segments into Float32Arrays for fast
 * zero-trig per-frame projection (used by the Canvas-2D fallback renderer).
 */
export function precomputeHornStrands(
  strands: readonly HornStrand[],
  stepsPerLoop = 20,
  minorRatio = TORUS_MINOR_RATIO,
): PrecomputedHornStrands {
  const segCount = strands.length * stepsPerLoop;
  const x1 = new Float32Array(segCount);
  const y1 = new Float32Array(segCount);
  const z1 = new Float32Array(segCount);
  const nx1 = new Float32Array(segCount);
  const ny1 = new Float32Array(segCount);
  const nz1 = new Float32Array(segCount);
  const x2 = new Float32Array(segCount);
  const y2 = new Float32Array(segCount);
  const z2 = new Float32Array(segCount);
  const nx2 = new Float32Array(segCount);
  const ny2 = new Float32Array(segCount);
  const nz2 = new Float32Array(segCount);
  const ringMid = new Float32Array(segCount);
  const strandU0 = new Float32Array(segCount);
  const tone = new Float32Array(segCount);

  const vStart = -Math.PI * 0.5;
  let idx = 0;
  for (let s = 0; s < strands.length; s++) {
    const strand = strands[s];
    for (let i = 0; i < stepsPerLoop; i++) {
      const vA = vStart + (i / stepsPerLoop) * Math.PI * 2;
      const vB = vStart + ((i + 1) / stepsPerLoop) * Math.PI * 2;
      const pA = evalHornStrandPoint(strand, vA, minorRatio);
      const pB = evalHornStrandPoint(strand, vB, minorRatio);
      x1[idx] = pA.x;
      y1[idx] = pA.y;
      z1[idx] = pA.z;
      nx1[idx] = pA.nx;
      ny1[idx] = pA.ny;
      nz1[idx] = pA.nz;
      x2[idx] = pB.x;
      y2[idx] = pB.y;
      z2[idx] = pB.z;
      nx2[idx] = pB.nx;
      ny2[idx] = pB.ny;
      nz2[idx] = pB.nz;
      ringMid[idx] = (pA.ring + pB.ring) * 0.5;
      strandU0[idx] = strand.u0;
      tone[idx] = strand.tone;
      idx++;
    }
  }

  return {
    segCount,
    x1,
    y1,
    z1,
    nx1,
    ny1,
    nz1,
    x2,
    y2,
    z2,
    nx2,
    ny2,
    nz2,
    ringMid,
    strandU0,
    tone,
  };
}

/**
 * Select the `bundleCount` (~30) strands nearest to `targetU` around the toroidal
 * ring for accent-pink bundle highlighting of the hovered/selected coin.
 */
export function selectHighlightStrandIndices(
  strands: readonly HornStrand[],
  targetU: number,
  bundleCount = TORUS_HIGHLIGHT_BUNDLE_COUNT,
): HighlightBundleSelection {
  if (strands.length === 0 || bundleCount <= 0) {
    return { indices: [], halfWidth: 0 };
  }
  const ranked = strands.map((s, idx) => ({
    idx,
    dist: angularDistance(s.u0, targetU),
  }));
  ranked.sort((a, b) => a.dist - b.dist);
  const picked = ranked.slice(0, Math.min(bundleCount, ranked.length));
  return {
    indices: picked.map(p => p.idx),
    halfWidth: picked.length > 0 ? picked[picked.length - 1].dist + 1e-4 : 0,
  };
}

/**
 * Generate ~5,024 deterministic woven fibre segments along helical toroidal and
 * poloidal paths on the torus surface for a dense spun-silk surface texture.
 */
export function generateTorusFibres(): FibreSegment[] {
  const rand = mulberry32(0x51a70f13);
  const segments: FibreSegment[] = [];

  // 1) 56 helical toroidal strands x 60 segments = 3,360 segments.
  const toroidalStrands = 56;
  const toroidalSteps = 60;
  for (let s = 0; s < toroidalStrands; s++) {
    const baseV = (s / toroidalStrands) * Math.PI * 2 + (rand() - 0.5) * 0.16;
    const wind = (s % 2 === 0 ? 1 : -1) * (1.6 + rand() * 1.9);
    const wobbleAmp = 0.08 + rand() * 0.16;
    const wobbleFreq = 2 + Math.floor(rand() * 4);
    const wobblePhase = rand() * Math.PI * 2;
    const tone = rand();

    for (let i = 0; i < toroidalSteps; i++) {
      const t1 = i / toroidalSteps;
      const t2 = (i + 1) / toroidalSteps;
      const u1 = t1 * Math.PI * 2;
      const u2 = t2 * Math.PI * 2;
      const v1 = baseV + wind * u1 + Math.sin(u1 * wobbleFreq + wobblePhase) * wobbleAmp;
      const v2 = baseV + wind * u2 + Math.sin(u2 * wobbleFreq + wobblePhase) * wobbleAmp;
      segments.push({ u1, v1, u2, v2, kind: 'toroidal', tone });
    }
  }

  // 2) 64 poloidal / woven cross-ribs x 26 segments = 1,664 segments.
  const poloidalLoops = 64;
  const poloidalSteps = 26;
  for (let s = 0; s < poloidalLoops; s++) {
    const baseU = (s / poloidalLoops) * Math.PI * 2 + (rand() - 0.5) * 0.1;
    const skew = (rand() - 0.5) * 0.52;
    const waveAmp = 0.05 + rand() * 0.1;
    const wavePhase = rand() * Math.PI * 2;
    const tone = rand();

    for (let i = 0; i < poloidalSteps; i++) {
      const v1 = (i / poloidalSteps) * Math.PI * 2;
      const v2 = ((i + 1) / poloidalSteps) * Math.PI * 2;
      const u1 = baseU + skew * Math.sin(v1) + Math.cos(v1 * 2 + wavePhase) * waveAmp;
      const u2 = baseU + skew * Math.sin(v2) + Math.cos(v2 * 2 + wavePhase) * waveAmp;
      segments.push({ u1, v1, u2, v2, kind: 'poloidal', tone });
    }
  }

  return segments;
}

/**
 * Precompute unit-torus trigonometry for all fibre segments so each frame only
 * performs yaw rotation and 3x3 matrix projection (zero per-segment trig).
 */
export function precomputeTorusFibres(
  segments: readonly FibreSegment[],
  minorRatio = TORUS_MINOR_RATIO,
): PrecomputedFibres {
  const count = segments.length;
  const cosU1 = new Float32Array(count);
  const sinU1 = new Float32Array(count);
  const cosV1 = new Float32Array(count);
  const sinV1 = new Float32Array(count);
  const ring1 = new Float32Array(count);
  const z01 = new Float32Array(count);
  const cosU2 = new Float32Array(count);
  const sinU2 = new Float32Array(count);
  const cosV2 = new Float32Array(count);
  const sinV2 = new Float32Array(count);
  const ring2 = new Float32Array(count);
  const z02 = new Float32Array(count);
  const tone = new Float32Array(count);

  for (let i = 0; i < count; i++) {
    const seg = segments[i];
    const cv1 = Math.cos(seg.v1);
    const sv1 = Math.sin(seg.v1);
    const cv2 = Math.cos(seg.v2);
    const sv2 = Math.sin(seg.v2);
    cosU1[i] = Math.cos(seg.u1);
    sinU1[i] = Math.sin(seg.u1);
    cosV1[i] = cv1;
    sinV1[i] = sv1;
    ring1[i] = 1 + minorRatio * cv1;
    z01[i] = minorRatio * sv1;

    cosU2[i] = Math.cos(seg.u2);
    sinU2[i] = Math.sin(seg.u2);
    cosV2[i] = cv2;
    sinV2[i] = sv2;
    ring2[i] = 1 + minorRatio * cv2;
    z02[i] = minorRatio * sv2;
    tone[i] = seg.tone;
  }

  return {
    count,
    cosU1,
    sinU1,
    cosV1,
    sinV1,
    ring1,
    z01,
    cosU2,
    sinU2,
    cosV2,
    sinV2,
    ring2,
    z02,
    tone,
  };
}

/** Short rule tag for candidate labels (e.g. S1 / S4 / T4). */
export function shortRuleTag(slot?: PickSlotItem): string {
  if (!slot) return '';
  const src = slot.rule_sources?.[0] ?? '';
  if (src === 's1_slow') return 'S1';
  if (src === 's4_build') return 'S4';
  if (src === 't4_long_crowd') return 'T4';
  const rawTag = slot.rule_tags?.[0] ?? '';
  if (!rawTag) return '';
  const head = rawTag.split(/[·\s]/)[0];
  return head || rawTag.slice(0, 4);
}

/** Classify a contract using CURRENT rules only (held > pool long/short > top_signal > avoid > other). */
export function classifyTorusCategory(
  star: StarCoin | undefined,
  poolSlot: PickSlotItem | undefined,
  heldPos: LiveAutoPosition | undefined,
): TorusCategory {
  if (heldPos) return 'held';
  if (poolSlot) return poolSlot.direction === 'short' ? 'pool_short' : 'pool_long';
  if (star?.top_type != null || star?.is_lit) return 'top_signal';
  if (star?.hint_avoid) return 'avoid';
  return 'other';
}

/** Build all contract nodes on the torus from Desk data, candidate pool, and held live positions. */
export function buildTorusNodes(
  data: DeskData | undefined,
  slots: PickSlotItem[] | undefined,
  positions: LiveAutoPosition[] | undefined,
): TorusNode[] {
  const starMap = new Map<string, StarCoin>();
  for (const s of data?.stars ?? []) starMap.set(s.symbol, s);
  for (const [sym, s] of Object.entries(data?.extra_coins ?? {})) {
    if (!starMap.has(sym)) starMap.set(sym, s);
  }

  const heldMap = new Map<string, LiveAutoPosition>();
  for (const p of positions ?? []) {
    if (!heldMap.has(p.symbol)) heldMap.set(p.symbol, p);
  }

  const poolMap = new Map<string, PickSlotItem>();
  for (const slot of slots ?? []) {
    if (!poolMap.has(slot.symbol)) poolMap.set(slot.symbol, slot);
  }

  // Union of all stars + any held/pool symbols missing from stars.
  const allSymbols = new Set<string>(starMap.keys());
  for (const sym of heldMap.keys()) allSymbols.add(sym);
  for (const sym of poolMap.keys()) allSymbols.add(sym);

  const nodes: TorusNode[] = [];
  for (const sym of allSymbols) {
    const star = starMap.get(sym);
    const poolSlot = poolMap.get(sym);
    const heldPos = heldMap.get(sym);
    const phase: LivePhaseKey = star?.live_phase ?? (heldPos || poolSlot ? 'rally' : 'range');
    const category = classifyTorusCategory(star, poolSlot, heldPos);
    const color = TORUS_COLORS[category];
    const ringColor =
      category === 'held'
        ? heldPos?.side === 'short'
          ? TORUS_COLORS.pool_short
          : TORUS_COLORS.pool_long
        : undefined;
    const radius =
      category === 'held'
        ? 5.0
        : category === 'pool_long' || category === 'pool_short'
          ? 4.5
          : 2.0;

    nodes.push({
      symbol: sym,
      coin: coin(sym),
      star,
      phase,
      u: symbolToroidalAngle(sym),
      v: symbolPoloidalAngle(sym, phase),
      category,
      color,
      ringColor,
      radius,
      heldSide: heldPos?.side,
      poolSlot,
    });
  }
  return nodes;
}

/**
 * Build ordered link items for held positions + pool candidates (top 12 jev_visible first,
 * max 15 pool candidates drawn). Held positions come first with "持仓" prefix.
 */
export function buildTorusLinks(
  data: DeskData | undefined,
  slots: PickSlotItem[] | undefined,
  positions: LiveAutoPosition[] | undefined,
  jevCap = 12,
  maxPoolLinks = TORUS_MAX_POOL_LINKS,
): TorusLinkItem[] {
  const starMap = new Map<string, StarCoin>();
  for (const s of data?.stars ?? []) starMap.set(s.symbol, s);
  for (const [sym, s] of Object.entries(data?.extra_coins ?? {})) {
    if (!starMap.has(sym)) starMap.set(sym, s);
  }

  const slotBySymDir = new Map<string, PickSlotItem>();
  for (const slot of slots ?? []) {
    slotBySymDir.set(`${slot.symbol}:${slot.direction}`, slot);
  }

  const items: TorusLinkItem[] = [];
  const heldSymDirs = new Set<string>();

  for (let i = 0; i < (positions ?? []).length; i++) {
    const pos = positions![i];
    const symDir = `${pos.symbol}:${pos.side}`;
    heldSymDirs.add(symDir);
    const matchingSlot = slotBySymDir.get(symDir);
    const ruleTag = shortRuleTag(matchingSlot);
    const dirLabel = pos.side === 'short' ? '空' : '多';
    const shortName = coin(pos.symbol);
    const label = ruleTag ? `持仓 ${shortName} ${dirLabel} ${ruleTag}` : `持仓 ${shortName} ${dirLabel}`;
    items.push({
      key: `held:${symDir}`,
      symbol: pos.symbol,
      coin: shortName,
      direction: pos.side,
      isHeld: true,
      ruleTag,
      color: TORUS_COLORS.held,
      ringColor: pos.side === 'short' ? TORUS_COLORS.pool_short : TORUS_COLORS.pool_long,
      label,
      rank: -100 + i,
      jevVisible: true,
      star: starMap.get(pos.symbol),
    });
  }

  // Sort pool slots: jev_visible first, then by slot_index / original order; max maxPoolLinks.
  const rankedPool = (slots ?? [])
    .map((slot, idx) => {
      const visible =
        typeof slot.jev_visible === 'boolean'
          ? slot.jev_visible
          : !slot.not_listed && idx < jevCap;
      return { slot, idx, visible };
    })
    .filter(({ slot }) => !heldSymDirs.has(`${slot.symbol}:${slot.direction}`))
    .sort((a, b) => {
      if (a.visible !== b.visible) return a.visible ? -1 : 1;
      const ra = a.slot.slot_index || a.idx + 1;
      const rb = b.slot.slot_index || b.idx + 1;
      return ra - rb;
    })
    .slice(0, maxPoolLinks);

  for (const { slot, idx, visible } of rankedPool) {
    const dirLabel = slot.direction === 'short' ? '空' : '多';
    const ruleTag = shortRuleTag(slot);
    const shortName = coin(slot.symbol);
    const label = ruleTag ? `${shortName} ${dirLabel} ${ruleTag}` : `${shortName} ${dirLabel}`;
    items.push({
      key: `${slot.symbol}:${slot.direction}`,
      symbol: slot.symbol,
      coin: shortName,
      direction: slot.direction,
      isHeld: false,
      ruleTag,
      color: slot.direction === 'short' ? TORUS_COLORS.pool_short : TORUS_COLORS.pool_long,
      label,
      rank: slot.slot_index || idx + 1,
      jevVisible: visible,
      star: starMap.get(slot.symbol),
    });
  }

  return items;
}

/**
 * Diff previous and next link lists to track draw-on (enter), steady, and fade-out (exit)
 * animations. When `isInitial` is true, all current links start as steady (no entry flash).
 */
export function diffTorusLinks(
  prevStates: readonly LinkAnimState[],
  nextItems: readonly TorusLinkItem[],
  nowMs: number,
  isInitial: boolean,
): LinkAnimState[] {
  if (isInitial) {
    return nextItems.map(item => ({
      key: item.key,
      item,
      mode: 'steady',
      startedAt: nowMs,
    }));
  }

  const prevByKey = new Map<string, LinkAnimState>();
  for (const st of prevStates) prevByKey.set(st.key, st);

  const nextKeySet = new Set(nextItems.map(i => i.key));
  const result: LinkAnimState[] = [];

  for (const item of nextItems) {
    const prev = prevByKey.get(item.key);
    if (!prev || prev.mode === 'exit') {
      result.push({ key: item.key, item, mode: 'enter', startedAt: nowMs });
    } else if (prev.mode === 'enter' && nowMs - prev.startedAt < TORUS_PULSE_MS) {
      result.push({ key: item.key, item, mode: 'enter', startedAt: prev.startedAt });
    } else {
      result.push({ key: item.key, item, mode: 'steady', startedAt: prev.startedAt });
    }
  }

  for (const prev of prevStates) {
    if (nextKeySet.has(prev.key)) continue;
    if (prev.mode === 'exit') {
      if (nowMs - prev.startedAt < TORUS_EXIT_MS) {
        result.push(prev);
      }
    } else {
      result.push({ key: prev.key, item: prev.item, mode: 'exit', startedAt: nowMs });
    }
  }

  return result;
}

/**
 * Sequential order-conduit pulse schedule: conduits are INVISIBLE at rest
 * (lineAlpha = 0). Only ONE conduit appears at a time: the line draws on from
 * tentacle tip -> card together with its travelling glow over `durationMs`
 * (~1.2 s), then fades out completely over `fadeMs` (~0.4 s); the next conduit
 * starts `intervalMs` (5 s) after the previous started.
 */
export function computeConduitPulseSchedule(
  conduitCount: number,
  elapsedMs: number,
  intervalMs = CONDUIT_PULSE_INTERVAL_MS,
  durationMs = CONDUIT_PULSE_DURATION_MS,
  fadeMs = CONDUIT_PULSE_FADE_MS,
): ConduitPulseState {
  if (conduitCount <= 0 || intervalMs <= 0 || durationMs <= 0) {
    return { activeIndex: -1, progress: 0, intensity: 0, drawFraction: 0, lineAlpha: 0 };
  }
  const safeFade = Math.max(0, fadeMs);
  const totalWindow = durationMs + safeFade;
  const safeElapsed = Math.max(0, elapsedMs);
  const cycleMs = conduitCount * intervalMs;
  const inCycle = safeElapsed % cycleMs;
  const slotIndex = Math.floor(inCycle / intervalMs);
  const slotOffset = inCycle - slotIndex * intervalMs;
  if (slotOffset >= totalWindow) {
    return { activeIndex: -1, progress: 0, intensity: 0, drawFraction: 0, lineAlpha: 0 };
  }
  if (slotOffset < durationMs) {
    const progress = slotOffset / durationMs;
    const intensity = Math.sin(progress * Math.PI);
    const lineAlpha = Math.min(1, progress / 0.12);
    return {
      activeIndex: slotIndex,
      progress,
      intensity,
      drawFraction: progress,
      lineAlpha,
    };
  }
  const fadeT = safeFade > 0 ? (slotOffset - durationMs) / safeFade : 1;
  const remain = Math.max(0, 1 - fadeT);
  return {
    activeIndex: slotIndex,
    progress: 1,
    intensity: 0,
    drawFraction: 1,
    lineAlpha: remain * remain,
  };
}

/**
 * Conduits only render on wide desktop layouts (>= 1100 px) where OrdersPanel
 * sits beside the StarMap rather than stacked below/above it.
 */
export function shouldRenderOrderConduits(
  viewportWidth: number,
  starmapRight: number,
  ordersLeft: number,
  ordersWidth: number,
  minViewportPx = CONDUIT_MIN_VIEWPORT_PX,
): boolean {
  if (viewportWidth < minViewportPx) return false;
  if (ordersWidth <= 0) return false;
  return ordersLeft >= starmapRight - 24;
}

/**
 * Resolve the start point of a held position's order conduit in grid coordinates:
 * always starts from the held coin's projected tentacle TIP dot (even if far side,
 * marked isFront=false so the conduit draws dimmer); falls back only if no tip telemetry exists.
 */
export function resolveConduitStartPoint(
  tipClient: { x: number; y: number; isFront: boolean } | undefined,
  fallbackClient: { x: number; y: number },
  telemetryStageRect: { left: number; top: number },
  liveStageRect: { left: number; top: number } | null,
  gridRect: { left: number; top: number },
): ConduitStartPoint {
  const baseLeft = liveStageRect ? liveStageRect.left : telemetryStageRect.left;
  const baseTop = liveStageRect ? liveStageRect.top : telemetryStageRect.top;
  if (tipClient) {
    return {
      x: baseLeft + (tipClient.x - telemetryStageRect.left) - gridRect.left,
      y: baseTop + (tipClient.y - telemetryStageRect.top) - gridRect.top,
      isFront: tipClient.isFront,
      fromTip: true,
    };
  }
  return {
    x: baseLeft + (fallbackClient.x - telemetryStageRect.left) - gridRect.left,
    y: baseTop + (fallbackClient.y - telemetryStageRect.top) - gridRect.top,
    isFront: true,
    fromTip: false,
  };
}

/** Find the closest projected node within `hitRadius` px, favouring front/important nodes. */
export function hitTestTorusNodes(
  pointerX: number,
  pointerY: number,
  projected: ReadonlyArray<{ node: TorusNode; proj: TorusProjected }>,
  hitRadius = TORUS_HIT_RADIUS_PX,
): TorusNode | null {
  let best: { node: TorusNode; score: number } | null = null;
  const r2 = hitRadius * hitRadius;
  for (const { node, proj } of projected) {
    const px = proj.tipX ?? proj.x;
    const py = proj.tipY ?? proj.y;
    const dx = pointerX - px;
    const dy = pointerY - py;
    const dist2 = dx * dx + dy * dy;
    if (dist2 > r2) continue;
    // Prioritize closer pointer hits, with a tie-break bonus for held/pool and front-side nodes.
    const priorityBonus =
      node.category === 'held'
        ? -24
        : node.category === 'pool_long' || node.category === 'pool_short'
          ? -18
          : node.category === 'top_signal'
            ? -8
            : 0;
    const frontBonus = proj.isFront ? -6 : 6;
    const score = Math.sqrt(dist2) + priorityBonus * 0.25 + frontBonus * 0.25;
    if (!best || score < best.score) {
      best = { node, score };
    }
  }
  return best?.node ?? null;
}
