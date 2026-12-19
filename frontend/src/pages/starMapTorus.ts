import type { LiveAutoPosition, PickDirection, PickSlotItem } from '../types';
import type { LivePhaseKey } from '../signal/phase';
import { coin, type DeskData, type StarCoin } from './deskData';

export const TORUS_MINOR_RATIO = 0.42;
export const TORUS_TILT_X_RAD = (62 * Math.PI) / 180;
export const TORUS_VIEW_Y_RAD = (-22 * Math.PI) / 180;
export const TORUS_VIEW_Z_RAD = (-10 * Math.PI) / 180;
export const TORUS_REV_MS = 90_000;
export const TORUS_FROZEN_YAW_RAD = (35 * Math.PI) / 180;
export const TORUS_ENTER_MS = 900;
export const TORUS_PULSE_MS = 1800;
export const TORUS_EXIT_MS = 600;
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
  other: '#C9C3F2',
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
}

export interface FibreSegment {
  u1: number;
  v1: number;
  u2: number;
  v2: number;
  kind: 'toroidal' | 'poloidal';
  tone: number; // 0..1 subtle per-strand brightness variation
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
 * Stable poloidal angle v in [0, 2π) grouped by live phase band so phases form
 * distinct ribbons around the torus tube.
 */
export function symbolPoloidalAngle(symbol: string, phase: LivePhaseKey): number {
  const band = PHASE_BAND_INDEX[phase] ?? 4;
  const bandWidth = (Math.PI * 2) / 5;
  const bandCenter = band * bandWidth;
  // Secondary deterministic hash spreads contracts cleanly inside their phase band.
  const frac = (hashSymbol(`${symbol}:v`) / 0x100000000) - 0.5;
  const angle = bandCenter + frac * bandWidth * 0.74;
  return ((angle % (Math.PI * 2)) + Math.PI * 2) % (Math.PI * 2);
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

  // 1. Tilt about X (~62°) so the central hole opens toward the viewer.
  const cx = Math.cos(tiltX);
  const sx = Math.sin(tiltX);
  const y1 = y0 * cx - z0 * sx;
  const z1 = y0 * sx + z0 * cx;
  const ny1 = ny0 * cx - nz0 * sx;
  const nz1 = ny0 * sx + nz0 * cx;

  // 2. Slight turn about Y (front-left perspective matching reference).
  const cy = Math.cos(viewY);
  const sy = Math.sin(viewY);
  const x2 = x0 * cy + z1 * sy;
  const z2 = -x0 * sy + z1 * cy;
  const nx2 = nx0 * cy + nz1 * sy;
  const nz2 = -nx0 * sy + nz1 * cy;

  // 3. Subtle roll about Z to angle the hole cleanly.
  const cz = Math.cos(viewZ);
  const sz = Math.sin(viewZ);
  const x3 = x2 * cz - y1 * sz;
  const y3 = x2 * sz + y1 * cz;
  const nx3 = nx2 * cz - ny1 * sz;
  const ny3 = nx2 * sz + ny1 * cz;

  return { x: x3, y: y3, z: z2, nx: nx3, ny: ny3, nz: nz2 };
}

/** Project a 3D torus surface point onto 2D canvas coordinates. */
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
): TorusProjected {
  const pt = torusPoint3D(u, v, majorR, minorR, yaw, tiltX, viewY, viewZ);
  const camDist = majorR * 4.3;
  const denom = Math.max(majorR * 0.6, camDist - pt.z);
  const scale = camDist / denom;
  const maxExtent = majorR + minorR;
  const depthNorm = Math.max(0, Math.min(1, (pt.z + maxExtent) / (2 * maxExtent)));
  return {
    x: centerX + pt.x * scale,
    y: centerY - pt.y * scale,
    z: pt.z,
    scale,
    depthNorm,
    facing: pt.nz,
    isFront: pt.nz > -0.08 && pt.z > -majorR * 0.18,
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
 * Generate ~2,400 deterministic woven fibre segments along helical toroidal and
 * poloidal paths on the torus surface.
 */
export function generateTorusFibres(): FibreSegment[] {
  const rand = mulberry32(0x51a70f13);
  const segments: FibreSegment[] = [];

  // 1) 30 helical toroidal strands x 50 segments = 1,500 segments.
  const toroidalStrands = 30;
  const toroidalSteps = 50;
  for (let s = 0; s < toroidalStrands; s++) {
    const baseV = (s / toroidalStrands) * Math.PI * 2 + (rand() - 0.5) * 0.14;
    const wind = (s % 2 === 0 ? 1 : -1) * (1.8 + rand() * 1.4);
    const wobbleAmp = 0.08 + rand() * 0.14;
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

  // 2) 45 poloidal / woven cross-ribs x 20 segments = 900 segments.
  const poloidalLoops = 45;
  const poloidalSteps = 20;
  for (let s = 0; s < poloidalLoops; s++) {
    const baseU = (s / poloidalLoops) * Math.PI * 2 + (rand() - 0.5) * 0.08;
    const skew = (rand() - 0.5) * 0.42;
    const waveAmp = 0.05 + rand() * 0.08;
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
        ? 5.5
        : category === 'pool_long' || category === 'pool_short'
          ? 5.0
          : category === 'top_signal'
            ? 2.5
            : category === 'avoid'
              ? 2.2
              : 1.7;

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
    const dx = pointerX - proj.x;
    const dy = pointerY - proj.y;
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
