import type { LiveAutoPosition, PickDirection } from '../types';
import { coin, type DeskData, type StarCoin } from './deskData';

export const TORUS_MINOR_RATIO = 0.67;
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
export const TORUS_HELD_SPIKE_MIN_PX = 36;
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
export const TORUS_HIT_RADIUS_PX = 12;

export type TorusCategory = 'held' | 'up' | 'down' | 'flat';
export type TorusTagKind = 'r1' | 'r2' | 'r3' | 'cycle';

export const TORUS_COLORS: Record<TorusCategory, string> = {
  held: '#E8F1F8',
  up: '#39FF88',
  down: '#FF3B6B',
  flat: '#B9BCC9',
};

export const TORUS_TAG_COLORS: Record<TorusTagKind, string> = {
  r1: '#2EE6D6',
  r2: '#FFB020',
  r3: '#38BDF8',
  cycle: '#B794F6',
};

export interface TorusLegendItem {
  key: TorusCategory;
  label: string;
  color: string;
}

export interface TorusTagLegendItem {
  key: TorusTagKind;
  label: string;
  color: string;
}

export const TORUS_LEGEND: readonly TorusLegendItem[] = [
  { key: 'held', label: '持仓', color: TORUS_COLORS.held },
  { key: 'up', label: '上涨', color: TORUS_COLORS.up },
  { key: 'down', label: '下跌', color: TORUS_COLORS.down },
  { key: 'flat', label: '平盘', color: TORUS_COLORS.flat },
];

export const TORUS_TAG_LEGEND: readonly TorusTagLegendItem[] = [
  { key: 'cycle', label: '周期', color: TORUS_TAG_COLORS.cycle },
  { key: 'r1', label: 'R1', color: TORUS_TAG_COLORS.r1 },
  { key: 'r2', label: 'R2', color: TORUS_TAG_COLORS.r2 },
  { key: 'r3', label: 'R3', color: TORUS_TAG_COLORS.r3 },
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
  u: number;
  v: number;
  category: TorusCategory;
  color: string;
  ringColor?: string;
  radius: number;
  heldSide?: PickDirection;
  tags: string[];
  tagKinds: TorusTagKind[];
  tagRingColor?: string;
}

export interface TorusLinkItem {
  key: string;
  symbol: string;
  coin: string;
  direction: PickDirection;
  isHeld: boolean;
  color: string;
  ringColor?: string;
  label: string;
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

/**
 * Stable poloidal angle v grouped by 24h change band strictly inside the outer
 * half of the horn tube ([-0.42π, +0.42π], cos(v) >= 0.24, normalized to [0, 2π))
 * so nodes never sit inside or near the inner throat and tentacles always point
 * outward beyond the rim or across the face.
 */
export function symbolPoloidalAngle(symbol: string, change24h?: number | null): number {
  let bandCenter = 0;
  if (change24h != null && Number.isFinite(change24h)) {
    if (change24h >= 0.05) bandCenter = -0.28 * Math.PI;
    else if (change24h > 0.005) bandCenter = -0.14 * Math.PI;
    else if (change24h <= -0.05) bandCenter = 0.28 * Math.PI;
    else if (change24h < -0.005) bandCenter = 0.14 * Math.PI;
  }
  const bandHalf = 0.1 * Math.PI;
  const frac = (hashSymbol(`${symbol}:v`) / 0x100000000) - 0.5;
  const clamped = Math.max(
    -TORUS_OUTER_MAX_POLOIDAL_RAD,
    Math.min(TORUS_OUTER_MAX_POLOIDAL_RAD, bandCenter + frac * 2 * bandHalf),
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

/** Map contract activity (vol_x) to outward tentacle length clamped to [18, 60] px (>= 36 px for held). */
export function computeSpikeLengthPx(
  volX: number | null | undefined,
  category: TorusCategory = 'flat',
): number {
  const v = volX != null && Number.isFinite(volX) && volX > 0 ? volX : 0;
  const norm = Math.min(1, Math.log1p(v) / Math.log1p(25));
  const base = TORUS_SPIKE_MIN_PX + norm * (TORUS_SPIKE_MAX_PX - TORUS_SPIKE_MIN_PX);
  const minFloor = category === 'held' ? TORUS_HELD_SPIKE_MIN_PX : TORUS_SPIKE_MIN_PX;
  const boost = category === 'held' ? 8 : 0;
  return Math.max(minFloor, Math.min(TORUS_SPIKE_MAX_PX, base + boost));
}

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

  const availForDiscBottom = stageHeight - discTopY - bottomTentacleOverhangPx - minTopMarginPx;
  if (availForDiscBottom > 120 && majorR * safeSilH > availForDiscBottom) {
    majorR = Math.max(baseMajorR * 0.65, availForDiscBottom / safeSilH);
  }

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

export function evalHornStrandPoint(
  strand: HornStrand,
  v: number,
  minorRatio = TORUS_MINOR_RATIO,
): TorusPoint3D & { ring: number } {
  const cosV = Math.cos(v);
  const sinV = Math.sin(v);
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
    x1, y1, z1, nx1, ny1, nz1,
    x2, y2, z2, nx2, ny2, nz2,
    ringMid,
    strandU0,
    tone,
  };
}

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

/** Classify a contract by held status or 24h market direction (held > up/down > flat). */
export function classifyTorusCategory(
  star: StarCoin | undefined,
  heldPos: LiveAutoPosition | undefined,
): TorusCategory {
  if (heldPos) return 'held';
  if (star?.change_24h != null && Number.isFinite(star.change_24h)) {
    if (star.change_24h > 0.005) return 'up';
    if (star.change_24h < -0.005) return 'down';
  }
  return 'flat';
}

/** Extract distinct visual tag kinds in priority order: r1 > r2 > r3 > cycle. */
export function classifyNodeTagKinds(tags: readonly string[] | undefined): TorusTagKind[] {
  if (!tags?.length) return [];
  const hasR1 = tags.includes('r1');
  const hasR2 = tags.includes('r2');
  const hasR3 = tags.includes('r3');
  const hasCycle = tags.some(t => t.startsWith('cycle:'));
  const kinds: TorusTagKind[] = [];
  if (hasR1) kinds.push('r1');
  if (hasR2) kinds.push('r2');
  if (hasR3) kinds.push('r3');
  if (hasCycle) kinds.push('cycle');
  return kinds;
}

/** Build all contract nodes on the torus from Desk data and held live positions. */
export function buildTorusNodes(
  data: DeskData | undefined,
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

  const allSymbols = new Set<string>(starMap.keys());
  for (const sym of heldMap.keys()) allSymbols.add(sym);

  const nodes: TorusNode[] = [];
  for (const sym of allSymbols) {
    const star = starMap.get(sym);
    const heldPos = heldMap.get(sym);
    const category = classifyTorusCategory(star, heldPos);
    const color = TORUS_COLORS[category];
    const ringColor =
      category === 'held'
        ? heldPos?.side === 'short'
          ? TORUS_COLORS.down
          : TORUS_COLORS.up
        : undefined;
    const tags = star?.tags ? [...star.tags] : [];
    const tagKinds = classifyNodeTagKinds(tags);
    const tagRingColor = tagKinds.length > 0 ? TORUS_TAG_COLORS[tagKinds[0]] : undefined;
    const radius =
      category === 'held'
        ? 5.0
        : tagKinds.length > 0
          ? 3.1
          : category === 'flat'
            ? 2.0
            : 2.4;

    nodes.push({
      symbol: sym,
      coin: coin(sym),
      star,
      u: symbolToroidalAngle(sym),
      v: symbolPoloidalAngle(sym, star?.change_24h),
      category,
      color,
      ringColor,
      radius,
      heldSide: heldPos?.side,
      tags,
      tagKinds,
      tagRingColor,
    });
  }
  return nodes;
}

/** Build ordered link items for held positions (accessible buttons + entry/exit pulse). */
export function buildTorusLinks(
  data: DeskData | undefined,
  positions: LiveAutoPosition[] | undefined,
): TorusLinkItem[] {
  const starMap = new Map<string, StarCoin>();
  for (const s of data?.stars ?? []) starMap.set(s.symbol, s);
  for (const [sym, s] of Object.entries(data?.extra_coins ?? {})) {
    if (!starMap.has(sym)) starMap.set(sym, s);
  }

  const items: TorusLinkItem[] = [];
  for (const pos of positions ?? []) {
    const symDir = `${pos.symbol}:${pos.side}`;
    const dirLabel = pos.side === 'short' ? '空' : '多';
    const shortName = coin(pos.symbol);
    items.push({
      key: `held:${symDir}`,
      symbol: pos.symbol,
      coin: shortName,
      direction: pos.side,
      isHeld: true,
      color: TORUS_COLORS.held,
      ringColor: pos.side === 'short' ? TORUS_COLORS.down : TORUS_COLORS.up,
      label: `持仓 ${shortName} ${dirLabel}`,
      star: starMap.get(pos.symbol),
    });
  }

  return items;
}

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

/** Find the closest projected node within `hitRadius` px, favouring front/held nodes. */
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
    const priorityBonus =
      node.category === 'held'
        ? -24
        : node.tagKinds.length > 0
          ? -12
          : node.category === 'flat'
            ? 0
            : -6;
    const frontBonus = proj.isFront ? -6 : 6;
    const score = Math.sqrt(dist2) + priorityBonus * 0.25 + frontBonus * 0.25;
    if (!best || score < best.score) {
      best = { node, score };
    }
  }
  return best?.node ?? null;
}
