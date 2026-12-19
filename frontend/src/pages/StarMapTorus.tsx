import { useCallback, useEffect, useMemo, useRef, useState, type MouseEvent as ReactMouseEvent } from 'react';
import type { LiveAutoPosition, PickSlotsResponse } from '../types';
import { livePhaseLabels } from '../signal/phase';
import { coin, multiple, starTags, type DeskData, type StarCoin } from './deskData';
import {
  buildTorusLinks,
  buildTorusNodes,
  computeCameraMatrix,
  computeTorusSilhouette,
  diffTorusLinks,
  generateTorusFibres,
  hitTestTorusNodes,
  precomputeTorusFibres,
  projectTorusPoint,
  TORUS_CAM_DIST_RATIO,
  TORUS_ENTER_MS,
  TORUS_EXIT_MS,
  TORUS_FROZEN_YAW_RAD,
  TORUS_LEGEND,
  TORUS_MINOR_RATIO,
  TORUS_PULSE_MS,
  TORUS_REV_MS,
  type LinkAnimState,
  type TorusNode,
  type TorusProjected,
} from './starMapTorus';

const CAMERA = computeCameraMatrix();
const PRECOMPUTED_FIBRES = precomputeTorusFibres(generateTorusFibres());
const SILHOUETTE = computeTorusSilhouette();

// 8 back-to-front fibre depth/rim buckets:
// 0..2 back-facing (alpha 0.05..0.08), 3..7 front-facing lavender #b9b2ef -> near-white rim (alpha 0.18..0.30).
const BUCKET_STYLES: ReadonlyArray<{ stroke: string; width: number }> = [
  { stroke: 'rgba(158, 150, 223, 0.052)', width: 0.65 }, // 0: far back
  { stroke: 'rgba(168, 160, 230, 0.066)', width: 0.7 }, // 1: mid back
  { stroke: 'rgba(178, 171, 236, 0.080)', width: 0.75 }, // 2: near back
  { stroke: 'rgba(185, 178, 239, 0.180)', width: 0.8 }, // 3: front base (#b9b2ef)
  { stroke: 'rgba(196, 190, 244, 0.212)', width: 0.85 }, // 4: front mid
  { stroke: 'rgba(211, 206, 249, 0.246)', width: 0.9 }, // 5: front bright
  { stroke: 'rgba(229, 226, 254, 0.278)', width: 0.95 }, // 6: front near-rim
  { stroke: 'rgba(244, 242, 255, 0.300)', width: 1.05 }, // 7: silhouette rim sheen
];

interface AnchorPoint {
  x: number;
  y: number;
}

function isMotionFrozen(reducedMotion: boolean): boolean {
  if (reducedMotion) return true;
  if (
    typeof window !== 'undefined'
    && Boolean((window as Window & { __CI_FREEZE_MOTION__?: boolean }).__CI_FREEZE_MOTION__)
  ) {
    return true;
  }
  return false;
}

function formatTooltip(item: StarCoin | undefined, fallbackSym: string, fallbackPhase?: string): string {
  if (!item) {
    return `${coin(fallbackSym)}${fallbackPhase ? ` · ${fallbackPhase}` : ''}`;
  }
  return `${coin(item.symbol)} · ${livePhaseLabels[item.live_phase]} · ${starTags(item).join(' / ')} · 1h 成交 ${item.vol_x != null ? multiple(item.vol_x, 1) : '—'}`;
}

function estimateCubicLength(
  x0: number,
  y0: number,
  c1x: number,
  c1y: number,
  c2x: number,
  c2y: number,
  x1: number,
  y1: number,
): number {
  const chord = Math.hypot(x1 - x0, y1 - y0);
  const net =
    Math.hypot(c1x - x0, c1y - y0)
    + Math.hypot(c2x - c1x, c2y - c1y)
    + Math.hypot(x1 - c2x, y1 - c2y);
  return (chord + net) * 0.5;
}

function traceLoop(
  ctx: CanvasRenderingContext2D,
  pts: ReadonlyArray<{ x: number; y: number }>,
  scale: number,
  originX: number,
  originY: number,
): void {
  if (pts.length === 0) return;
  ctx.moveTo(originX + pts[0].x * scale, originY + pts[0].y * scale);
  for (let i = 1; i < pts.length; i++) {
    ctx.lineTo(originX + pts[i].x * scale, originY + pts[i].y * scale);
  }
  ctx.closePath();
}

function strokeBuckets(
  ctx: CanvasRenderingContext2D,
  buckets: number[][],
  fromIdx: number,
  toIdx: number,
): void {
  ctx.lineCap = 'round';
  for (let b = fromIdx; b <= toIdx; b++) {
    const coords = buckets[b];
    if (coords.length === 0) continue;
    const style = BUCKET_STYLES[b];
    ctx.strokeStyle = style.stroke;
    ctx.lineWidth = style.width;
    ctx.beginPath();
    for (let k = 0; k < coords.length; k += 4) {
      ctx.moveTo(coords[k], coords[k + 1]);
      ctx.lineTo(coords[k + 2], coords[k + 3]);
    }
    ctx.stroke();
  }
}

export default function StarMapTorus({
  data,
  slotsData,
  positions,
  symbol,
  pick,
  status,
  reducedMotion,
}: {
  data?: DeskData;
  slotsData?: PickSlotsResponse;
  positions?: LiveAutoPosition[];
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
  reducedMotion: boolean;
}) {
  const panelRef = useRef<HTMLElement | null>(null);
  const stageRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const labelBtnRefs = useRef<Map<string, HTMLButtonElement>>(new Map());
  const anchorsRef = useRef<Map<string, AnchorPoint>>(new Map());
  const projectedRef = useRef<Array<{ node: TorusNode; proj: TorusProjected }>>([]);
  const bucketCoordsRef = useRef<number[][]>(BUCKET_STYLES.map(() => []));
  const animStartRef = useRef<number | null>(null);
  const isVisibleRef = useRef(true);

  const [stageSize, setStageSize] = useState({ width: 560, height: 460 });
  const [hoveredSymbol, setHoveredSymbol] = useState<string | null>(null);
  const [linkStates, setLinkStates] = useState<LinkAnimState[]>([]);
  const hasMountedLinksRef = useRef(false);

  const slots = slotsData?.slots;
  const jevCap = slotsData?.jev_pool_cap ?? 12;

  const nodes = useMemo(
    () => buildTorusNodes(data, slots, positions),
    [data, slots, positions],
  );
  const nodeBySymbol = useMemo(() => {
    const map = new Map<string, TorusNode>();
    for (const n of nodes) map.set(n.symbol, n);
    return map;
  }, [nodes]);

  const currentLinks = useMemo(
    () => buildTorusLinks(data, slots, positions, jevCap),
    [data, slots, positions, jevCap],
  );

  // Diff candidate/held links for enter draw-on / exit fade-out animations.
  useEffect(() => {
    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    const isInitial = !hasMountedLinksRef.current;
    hasMountedLinksRef.current = true;
    setLinkStates(prev => diffTorusLinks(prev, currentLinks, now, isInitial));
  }, [currentLinks]);

  // Prune finished exit animations after TORUS_EXIT_MS so ghost entries disappear cleanly.
  useEffect(() => {
    if (!linkStates.some(st => st.mode === 'exit')) return;
    const timer = window.setTimeout(() => {
      const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
      setLinkStates(prev =>
        prev.filter(st => st.mode !== 'exit' || now - st.startedAt < TORUS_EXIT_MS),
      );
    }, TORUS_EXIT_MS + 40);
    return () => window.clearTimeout(timer);
  }, [linkStates]);

  const isBelow = stageSize.width < 520;
  const torusBandHeight = isBelow
    ? Math.min(390, Math.max(300, Math.round(stageSize.width * 1.14)))
    : stageSize.height;

  // Measure stage dimensions via ResizeObserver.
  useEffect(() => {
    const stage = stageRef.current;
    if (!stage) return;
    const measure = () => {
      const rect = stage.getBoundingClientRect();
      const w = Math.max(260, Math.round(rect.width || stage.clientWidth || 560));
      const h = Math.max(320, Math.round(rect.height || stage.clientHeight || 460));
      setStageSize(prev => (prev.width === w && prev.height === h ? prev : { width: w, height: h }));
    };
    measure();
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(measure);
    observer.observe(stage);
    return () => observer.disconnect();
  }, [status, nodes.length, currentLinks.length]);

  // Measure label button left-edge (desktop) or top-left (mobile) anchors for Bezier link endpoints.
  const measureAnchors = useCallback(() => {
    const stage = stageRef.current;
    if (!stage) return;
    const stageRect = stage.getBoundingClientRect();
    const below = stageRect.width > 0 ? stageRect.width < 520 : isBelow;
    const next = new Map<string, AnchorPoint>();
    for (const [key, btnEl] of labelBtnRefs.current.entries()) {
      const btnRect = btnEl.getBoundingClientRect();
      next.set(
        key,
        below
          ? {
              x: btnRect.left - stageRect.left + 12,
              y: btnRect.top - stageRect.top,
            }
          : {
              x: btnRect.left - stageRect.left,
              y: btnRect.top - stageRect.top + btnRect.height * 0.5,
            },
      );
    }
    anchorsRef.current = next;
  }, [isBelow]);

  useEffect(() => {
    measureAnchors();
  }, [measureAnchors, stageSize, linkStates]);

  // Pause rAF when panel is off-screen (IntersectionObserver).
  useEffect(() => {
    const panel = panelRef.current;
    if (!panel || typeof IntersectionObserver === 'undefined') return;
    const io = new IntersectionObserver(
      entries => {
        isVisibleRef.current = entries.some(e => e.isIntersecting);
      },
      { threshold: 0.05 },
    );
    io.observe(panel);
    return () => io.disconnect();
  }, []);

  // Draw one frame of the 3D torus, body fill, dark hole, fibres, nodes, and candidate Bezier links.
  const drawFrame = useCallback(
    (nowMs: number, frozen: boolean) => {
      const canvas = canvasRef.current;
      if (!canvas) return;
      const ctx = canvas.getContext('2d');
      if (!ctx) return;

      measureAnchors();

      const { width, height } = stageSize;
      const dpr = Math.min(typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1, 2);
      const targetW = Math.round(width * dpr);
      const targetH = Math.round(height * dpr);
      if (canvas.width !== targetW || canvas.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
      }

      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);

      if (animStartRef.current === null) animStartRef.current = nowMs;
      const elapsed = nowMs - animStartRef.current;
      const yaw = frozen
        ? TORUS_FROZEN_YAW_RAD
        : TORUS_FROZEN_YAW_RAD + ((elapsed % TORUS_REV_MS) / TORUS_REV_MS) * Math.PI * 2;

      // Split: left ~66% torus stage, right ~34% label column (or full width above labels on mobile).
      const torusStageW = isBelow ? width : Math.round(width * 0.66);
      const torusAreaH = isBelow ? torusBandHeight : height;

      // Size torus so outer width is ~92% of stage width while staying cleanly inside stage height.
      const majorR = Math.min(
        (torusStageW * 0.92) / SILHOUETTE.width,
        (torusAreaH * 0.9) / SILHOUETTE.height,
      );
      const minorR = majorR * TORUS_MINOR_RATIO;
      const visCx = torusStageW * 0.5;
      const visCy = torusAreaH * 0.5;
      const originX = visCx - SILHOUETTE.centerX * majorR;
      const originY = visCy - SILHOUETTE.centerY * majorR;
      const outerHalfW = (SILHOUETTE.width * majorR) * 0.5;
      const outerHalfH = (SILHOUETTE.height * majorR) * 0.5;

      // 1) Subtle radial ambient glow behind the torus.
      const glow = ctx.createRadialGradient(
        visCx,
        visCy,
        majorR * 0.2,
        visCx,
        visCy,
        Math.max(outerHalfW, outerHalfH) * 1.38,
      );
      glow.addColorStop(0, 'rgba(185, 178, 239, 0.11)');
      glow.addColorStop(0.55, 'rgba(128, 120, 210, 0.045)');
      glow.addColorStop(1, 'rgba(4, 6, 10, 0)');
      ctx.fillStyle = glow;
      ctx.fillRect(0, 0, torusStageW, torusAreaH);

      // 2) Soft lavender body fill inside the torus silhouette (excluding the inner hole).
      const bodyGrad = ctx.createLinearGradient(
        visCx - outerHalfW,
        visCy - outerHalfH * 0.4,
        visCx + outerHalfW,
        visCy + outerHalfH * 0.4,
      );
      bodyGrad.addColorStop(0, 'rgba(202, 196, 248, 0.12)');
      bodyGrad.addColorStop(0.42, 'rgba(176, 168, 235, 0.085)');
      bodyGrad.addColorStop(0.75, 'rgba(156, 148, 222, 0.095)');
      bodyGrad.addColorStop(1, 'rgba(216, 211, 252, 0.115)');
      ctx.save();
      ctx.beginPath();
      traceLoop(ctx, SILHOUETTE.outer, majorR, originX, originY);
      traceLoop(ctx, SILHOUETTE.hole, majorR, originX, originY);
      ctx.fillStyle = bodyGrad;
      ctx.fill('evenodd');
      ctx.restore();

      // 3) Rotate & project ~5,024 precomputed fibres using camera matrix (zero per-segment trig).
      const buckets = bucketCoordsRef.current;
      for (let b = 0; b < buckets.length; b++) buckets[b].length = 0;

      const cosYaw = Math.cos(yaw);
      const sinYaw = Math.sin(yaw);
      const {
        m00, m01, m02,
        m10, m11, m12,
        m20, m21, m22,
      } = CAMERA;
      const cam = TORUS_CAM_DIST_RATIO;
      const maxExtent = 1 + TORUS_MINOR_RATIO;
      const invTwoExtent = 1 / (2 * maxExtent);
      const {
        count,
        cosU1, sinU1, cosV1, sinV1, ring1, z01,
        cosU2, sinU2, cosV2, sinV2, ring2, z02,
        tone,
      } = PRECOMPUTED_FIBRES;

      const motes: number[] = [];
      for (let i = 0; i < count; i++) {
        const cU1 = cosU1[i] * cosYaw - sinU1[i] * sinYaw;
        const sU1 = sinU1[i] * cosYaw + cosU1[i] * sinYaw;
        const cv1 = cosV1[i];
        const sv1 = sinV1[i];
        const nz1 = m20 * (cv1 * cU1) + m21 * (cv1 * sU1) + m22 * sv1;

        const cU2 = cosU2[i] * cosYaw - sinU2[i] * sinYaw;
        const sU2 = sinU2[i] * cosYaw + cosU2[i] * sinYaw;
        const cv2 = cosV2[i];
        const sv2 = sinV2[i];
        const nz2 = m20 * (cv2 * cU2) + m21 * (cv2 * sU2) + m22 * sv2;

        const facing = (nz1 + nz2) * 0.5;
        // Skip half of back-facing fibres for performance while keeping subtle translucent depth.
        if (facing <= -0.05 && (i & 1) === 1) continue;

        const r1 = ring1[i];
        const x01 = r1 * cU1;
        const y01 = r1 * sU1;
        const z1a = z01[i];
        const x1 = m00 * x01 + m01 * y01 + m02 * z1a;
        const y1 = m10 * x01 + m11 * y01 + m12 * z1a;
        const z1 = m20 * x01 + m21 * y01 + m22 * z1a;
        const sc1 = (cam / (cam - z1)) * majorR;
        const sx1 = originX + x1 * sc1;
        const sy1 = originY - y1 * sc1;

        const r2 = ring2[i];
        const x02 = r2 * cU2;
        const y02 = r2 * sU2;
        const z2a = z02[i];
        const x2 = m00 * x02 + m01 * y02 + m02 * z2a;
        const y2 = m10 * x02 + m11 * y02 + m12 * z2a;
        const z2 = m20 * x02 + m21 * y02 + m22 * z2a;
        const sc2 = (cam / (cam - z2)) * majorR;
        const sx2 = originX + x2 * sc2;
        const sy2 = originY - y2 * sc2;

        const zMid = (z1 + z2) * 0.5;
        const depth = Math.max(0, Math.min(1, (zMid + maxExtent) * invTwoExtent));

        let bucketIdx: number;
        if (facing <= -0.05) {
          bucketIdx = depth < 0.35 ? 0 : depth < 0.58 ? 1 : 2;
        } else {
          // Grazing silhouette rims brighten toward near-white (#f4f2ff).
          const rim = Math.pow(Math.max(0, 1 - Math.abs(facing)), 1.65);
          const lum = depth * 0.42 + rim * 0.48 + tone[i] * 0.14;
          if (lum > 0.86) bucketIdx = 7;
          else if (lum > 0.72) bucketIdx = 6;
          else if (lum > 0.58) bucketIdx = 5;
          else if (lum > 0.44) bucketIdx = 4;
          else bucketIdx = 3;

          if ((i & 15) === 0 && depth > 0.42) {
            motes.push((sx1 + sx2) * 0.5, (sy1 + sy2) * 0.5);
          }
        }
        buckets[bucketIdx].push(sx1, sy1, sx2, sy2);
      }

      // Draw back-facing fibres first (buckets 0..2, alpha 0.05..0.08).
      strokeBuckets(ctx, buckets, 0, 2);

      // 4) Darker inner hole opening + faint luminous glow ring around the hole lip.
      const holeCx = originX + SILHOUETTE.holeCenterX * majorR;
      const holeCy = originY + SILHOUETTE.holeCenterY * majorR;
      const holeRad = Math.max(SILHOUETTE.holeWidth, SILHOUETTE.holeHeight) * majorR * 0.58;
      const holeGrad = ctx.createRadialGradient(holeCx, holeCy, holeRad * 0.12, holeCx, holeCy, holeRad);
      holeGrad.addColorStop(0, 'rgba(3, 5, 10, 0.94)');
      holeGrad.addColorStop(0.75, 'rgba(5, 8, 15, 0.86)');
      holeGrad.addColorStop(1, 'rgba(18, 22, 38, 0.62)');
      ctx.save();
      ctx.beginPath();
      traceLoop(ctx, SILHOUETTE.hole, majorR, originX, originY);
      ctx.fillStyle = holeGrad;
      ctx.fill();
      ctx.strokeStyle = 'rgba(185, 178, 239, 0.16)';
      ctx.lineWidth = 6;
      ctx.stroke();
      ctx.strokeStyle = 'rgba(235, 231, 255, 0.34)';
      ctx.lineWidth = 1.5;
      ctx.stroke();
      ctx.restore();

      // 5) Project all contract nodes and sort back-to-front.
      const projectedList: Array<{ node: TorusNode; proj: TorusProjected }> = nodes.map(node => ({
        node,
        proj: projectTorusPoint(node.u, node.v, majorR, minorR, yaw, originX, originY),
      }));
      projectedList.sort((a, b) => a.proj.z - b.proj.z);
      projectedRef.current = projectedList;

      const projBySymbol = new Map<string, { node: TorusNode; proj: TorusProjected }>();
      for (const entry of projectedList) projBySymbol.set(entry.node.symbol, entry);

      // Draw back-side contract points before front fibres (dimmed).
      for (const { node, proj } of projectedList) {
        if (proj.isFront) continue;
        const r = Math.max(1.2, node.radius * proj.scale * 0.78);
        ctx.save();
        ctx.globalAlpha = node.category === 'other' ? 0.2 : 0.36;
        ctx.fillStyle = node.color;
        ctx.beginPath();
        ctx.arc(proj.x, proj.y, r, 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      }

      // 6) Draw front-facing dense woven fibres (buckets 3..7, alpha 0.18..0.30).
      strokeBuckets(ctx, buckets, 3, 7);

      // Subtle near-white rim sheen on outer silhouette edge.
      ctx.save();
      ctx.beginPath();
      traceLoop(ctx, SILHOUETTE.outer, majorR, originX, originY);
      ctx.strokeStyle = 'rgba(185, 178, 239, 0.09)';
      ctx.lineWidth = 4.5;
      ctx.stroke();
      ctx.strokeStyle = 'rgba(234, 230, 255, 0.24)';
      ctx.lineWidth = 1.4;
      ctx.stroke();
      ctx.restore();

      // Delicate lavender-white weave highlight motes on front dome.
      if (motes.length > 0) {
        ctx.fillStyle = 'rgba(236, 233, 255, 0.28)';
        for (let k = 0; k < motes.length; k += 2) {
          ctx.fillRect(motes[k], motes[k + 1], 1.2, 1.2);
        }
      }

      // 7) Smooth thin Bezier links from node to label's left edge (1px normal, 1.6px held).
      const anchors = anchorsRef.current;
      for (let i = 0; i < linkStates.length; i++) {
        const st = linkStates[i];
        const entry = projBySymbol.get(st.item.symbol);
        if (!entry) continue;
        const { proj } = entry;

        const fallbackX = isBelow
          ? ((i % 2) * 0.5 + 0.08) * width
          : torusStageW + 16;
        const fallbackY = isBelow
          ? torusBandHeight + 12 + Math.floor(i / 2) * 50
          : 28 + i * 26;
        const anchor = anchors.get(st.key) ?? { x: fallbackX, y: fallbackY };

        const isActive =
          hoveredSymbol === st.item.symbol || (hoveredSymbol === null && symbol === st.item.symbol);
        const dimOther = hoveredSymbol !== null && hoveredSymbol !== st.item.symbol;

        let alpha = st.item.isHeld
          ? proj.isFront
            ? 0.9
            : 0.38
          : proj.isFront
            ? st.item.jevVisible
              ? 0.72
              : 0.38
            : 0.24;
        if (isActive) alpha = Math.min(1, alpha + 0.28);
        else if (dimOther) alpha *= 0.4;

        let drawFraction = 1;
        if (!frozen && st.mode === 'enter') {
          drawFraction = Math.max(0.02, Math.min(1, (nowMs - st.startedAt) / TORUS_ENTER_MS));
        } else if (st.mode === 'exit') {
          const exitRatio = Math.max(0, 1 - (nowMs - st.startedAt) / TORUS_EXIT_MS);
          alpha *= frozen ? 0 : exitRatio;
          if (alpha <= 0.01) continue;
        }

        let cp1x: number;
        let cp1y: number;
        let cp2x: number;
        let cp2y: number;
        if (isBelow) {
          const dy = Math.max(32, anchor.y - proj.y);
          cp1x = proj.x;
          cp1y = proj.y + dy * 0.46;
          cp2x = anchor.x;
          cp2y = anchor.y - dy * 0.36;
        } else {
          const dx = Math.max(36, anchor.x - proj.x);
          cp1x = proj.x + dx * 0.45;
          cp1y = proj.y + (anchor.y - proj.y) * 0.08;
          cp2x = anchor.x - Math.min(76, dx * 0.38);
          cp2y = anchor.y;
        }

        ctx.save();
        ctx.strokeStyle = st.item.color;
        ctx.globalAlpha = alpha;
        ctx.lineWidth = st.item.isHeld
          ? isActive
            ? 2.2
            : 1.6
          : isActive
            ? 1.6
            : 1.0;
        if (drawFraction < 1) {
          const approxLen = estimateCubicLength(
            proj.x,
            proj.y,
            cp1x,
            cp1y,
            cp2x,
            cp2y,
            anchor.x,
            anchor.y,
          );
          ctx.setLineDash([approxLen * drawFraction, approxLen + 8]);
        }
        ctx.beginPath();
        ctx.moveTo(proj.x, proj.y);
        ctx.bezierCurveTo(cp1x, cp1y, cp2x, cp2y, anchor.x, anchor.y);
        ctx.stroke();
        ctx.setLineDash([]);
        ctx.restore();
      }

      // 8) Draw front-side contract nodes (other = 2px @ ~0.65 alpha; candidate/held glowing).
      const enteringBySym = new Map<string, number>();
      if (!frozen) {
        for (const st of linkStates) {
          if (st.mode === 'enter' && nowMs - st.startedAt < TORUS_PULSE_MS) {
            enteringBySym.set(st.item.symbol, nowMs - st.startedAt);
          }
        }
      }

      for (const { node, proj } of projectedList) {
        if (!proj.isFront) continue;
        const isHighlighted = hoveredSymbol === node.symbol || symbol === node.symbol;
        const r =
          node.category === 'other'
            ? node.radius * (0.94 + proj.depthNorm * 0.12)
            : node.radius * (0.86 + proj.depthNorm * 0.24);

        // Glowing radial halo for held / candidate / top_signal nodes.
        if (
          node.category === 'held'
          || node.category === 'pool_long'
          || node.category === 'pool_short'
          || node.category === 'top_signal'
        ) {
          const haloR =
            node.category === 'held'
              ? r * 3.2
              : node.category === 'top_signal'
                ? r * 2.5
                : r * 2.8;
          const haloColor = node.ringColor ?? node.color;
          const grad = ctx.createRadialGradient(proj.x, proj.y, r * 0.2, proj.x, proj.y, haloR);
          grad.addColorStop(0, haloColor);
          grad.addColorStop(1, 'rgba(4, 6, 10, 0)');
          ctx.save();
          ctx.globalAlpha = isHighlighted ? 0.56 : node.category === 'top_signal' ? 0.3 : 0.44;
          ctx.fillStyle = grad;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, haloR, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        }

        // 3x pulse ring for newly entered candidates.
        const enterAge = enteringBySym.get(node.symbol);
        if (enterAge != null) {
          const cycleFrac = (enterAge % 600) / 600;
          const pulseR = r + 2 + cycleFrac * 14;
          ctx.save();
          ctx.strokeStyle = node.ringColor ?? node.color;
          ctx.globalAlpha = (1 - cycleFrac) * 0.85;
          ctx.lineWidth = 1.4;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, pulseR, 0, Math.PI * 2);
          ctx.stroke();
          ctx.restore();
        }

        // Main node core.
        ctx.save();
        ctx.globalAlpha =
          node.category === 'other'
            ? 0.58 + proj.depthNorm * 0.14
            : 0.8 + proj.depthNorm * 0.2;
        ctx.fillStyle = node.category === 'other' ? '#DCD8FA' : node.color;
        ctx.beginPath();
        ctx.arc(proj.x, proj.y, r, 0, Math.PI * 2);
        ctx.fill();

        if (node.category === 'held' && node.ringColor) {
          ctx.strokeStyle = node.ringColor;
          ctx.lineWidth = 2;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, r + 1.4, 0, Math.PI * 2);
          ctx.stroke();
        } else if (node.category === 'pool_long' || node.category === 'pool_short') {
          ctx.fillStyle = '#E8F1F8';
          ctx.globalAlpha = 0.84;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, Math.max(1.4, r * 0.34), 0, Math.PI * 2);
          ctx.fill();
        }

        if (isHighlighted) {
          ctx.strokeStyle = '#E8F1F8';
          ctx.globalAlpha = 0.95;
          ctx.lineWidth = 1.6;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, r + 4, 0, Math.PI * 2);
          ctx.stroke();
        }
        ctx.restore();
      }
    },
    [hoveredSymbol, isBelow, linkStates, measureAnchors, nodes, stageSize, symbol, torusBandHeight],
  );

  // Animation loop (rAF capped 60fps, paused when hidden or offscreen; single static frame when frozen).
  useEffect(() => {
    if (status || nodes.length === 0) return;
    const frozen = isMotionFrozen(reducedMotion);
    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    drawFrame(now, frozen);
    if (frozen) return;

    let rafId = 0;
    let lastDraw = now;
    const tick = (ts: number) => {
      rafId = window.requestAnimationFrame(tick);
      if (document.hidden || !isVisibleRef.current) return;
      if (ts - lastDraw < 16) return;
      lastDraw = ts;
      drawFrame(ts, false);
    };
    rafId = window.requestAnimationFrame(tick);

    const onVisibility = () => {
      if (!document.hidden && isVisibleRef.current) {
        const t = typeof performance !== 'undefined' ? performance.now() : Date.now();
        lastDraw = t;
        drawFrame(t, false);
      }
    };
    document.addEventListener('visibilitychange', onVisibility);
    return () => {
      window.cancelAnimationFrame(rafId);
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [drawFrame, nodes.length, reducedMotion, status]);

  const handleCanvasMove = useCallback((event: ReactMouseEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const rect = canvas.getBoundingClientRect();
    const hit = hitTestTorusNodes(
      event.clientX - rect.left,
      event.clientY - rect.top,
      projectedRef.current,
    );
    setHoveredSymbol(hit?.symbol ?? null);
  }, []);

  const handleCanvasClick = useCallback(
    (event: ReactMouseEvent<HTMLCanvasElement>) => {
      const canvas = canvasRef.current;
      if (!canvas) return;
      const rect = canvas.getBoundingClientRect();
      const hit = hitTestTorusNodes(
        event.clientX - rect.left,
        event.clientY - rect.top,
        projectedRef.current,
      );
      if (hit) pick(hit.symbol);
    },
    [pick],
  );

  const contractCount = data?.header.contracts ?? nodes.length;
  const candidateCount = slotsData?.total_candidates ?? slots?.length ?? 0;
  const heldCount = positions?.length ?? 0;

  const hoveredNode = hoveredSymbol ? nodeBySymbol.get(hoveredSymbol) : undefined;
  const visibleLabels = linkStates.filter(st => st.mode !== 'exit');
  const canvasAria = `全市场星图：${contractCount} 合约，候选 ${candidateCount}，持仓 ${heldCount}`;

  return (
    <section ref={panelRef} className="dn-panel dn-starmap" aria-label="全市场星图">
      <div className="dn-panel-head">
        <h2>◆ 全市场星图</h2>
        <span className="dn-panel-sub">
          {contractCount} 合约 · 候选 {candidateCount} · 持仓 {heldCount}
        </span>
      </div>
      {status ? (
        <p className="dn-empty" role={status.includes('失败') ? 'alert' : 'status'}>
          {status}
        </p>
      ) : !data?.stars.length ? (
        <p className="dn-empty">暂无合约数据</p>
      ) : (
        <>
          <div
            ref={stageRef}
            className={`dn-torus-stage${isBelow ? ' is-below' : ''}`}
          >
            {hoveredNode && (
              <div className="dn-star-tooltip">
                {formatTooltip(
                  hoveredNode.star,
                  hoveredNode.symbol,
                  livePhaseLabels[hoveredNode.phase],
                )}
              </div>
            )}
            <canvas
              ref={canvasRef}
              className="dn-torus-canvas"
              role="img"
              aria-label={canvasAria}
              style={{ cursor: hoveredNode ? 'pointer' : 'default' }}
              onMouseMove={handleCanvasMove}
              onMouseLeave={() => setHoveredSymbol(null)}
              onClick={handleCanvasClick}
            />
            {visibleLabels.length > 0 && (
              <div
                className={`dn-torus-labels${isBelow ? ' is-below' : ''}`}
                role="group"
                aria-label="星图候选连线"
                style={isBelow ? { marginTop: `${torusBandHeight}px` } : undefined}
              >
                {visibleLabels.map(st => {
                  const item = st.item;
                  const isPressed = item.symbol === symbol;
                  const isHover = hoveredSymbol === item.symbol;
                  return (
                    <button
                      key={st.key}
                      ref={el => {
                        if (el) labelBtnRefs.current.set(st.key, el);
                        else labelBtnRefs.current.delete(st.key);
                      }}
                      type="button"
                      className={`dn-torus-label-btn${item.isHeld ? ' is-held' : ''}${st.mode === 'enter' ? ' is-entering' : ''}${isHover ? ' is-hovered' : ''}`}
                      aria-pressed={isPressed}
                      title={formatTooltip(item.star, item.symbol)}
                      onClick={() => pick(item.symbol)}
                      onMouseEnter={() => setHoveredSymbol(item.symbol)}
                      onMouseLeave={() => setHoveredSymbol(cur => (cur === item.symbol ? null : cur))}
                      onFocus={() => setHoveredSymbol(item.symbol)}
                      onBlur={() => setHoveredSymbol(cur => (cur === item.symbol ? null : cur))}
                    >
                      <span
                        className={`dn-torus-dot${item.isHeld ? ' is-held' : ''}`}
                        style={{
                          backgroundColor: item.color,
                          borderColor: item.ringColor ?? item.color,
                        }}
                        aria-hidden="true"
                      />
                      <span className="dn-torus-label-text">{item.label}</span>
                    </button>
                  );
                })}
              </div>
            )}
          </div>
          <div className="dn-legend">
            {TORUS_LEGEND.map(entry => (
              <span key={entry.key}>
                <span
                  className={`dn-legend-dot${entry.key === 'held' ? ' is-held' : ''}`}
                  style={{ color: entry.color }}
                  aria-hidden="true"
                >
                  ●
                </span>{' '}
                <span>{entry.label}</span>
              </span>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
