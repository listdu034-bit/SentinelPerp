import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
  type MutableRefObject,
  type PointerEvent as ReactPointerEvent,
} from 'react';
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
  TORUS_TILT_X_RAD,
  TORUS_VIEW_Y_RAD,
  TORUS_VIEW_Z_RAD,
  type LinkAnimState,
  type TorusNode,
  type TorusProjected,
} from './starMapTorus';
import { createTorusWebGLRenderer, type TorusWebGLRenderer } from './torusWebGL';

export interface TorusAnchorTelemetry {
  active: boolean;
  throatClient: { x: number; y: number };
  stageRect: { left: number; top: number; width: number; height: number };
  nodeClientBySymbol: Map<string, { x: number; y: number; isFront: boolean }>;
}

const PRECOMPUTED_FIBRES = precomputeTorusFibres(generateTorusFibres());
const SILHOUETTE = computeTorusSilhouette();

// Canvas 2D fallback buckets (used when WebGL is unavailable, e.g. jsdom / software headless)
const BUCKET_STYLES: ReadonlyArray<{ stroke: string; width: number }> = [
  { stroke: 'rgba(158, 150, 223, 0.052)', width: 0.65 },
  { stroke: 'rgba(168, 160, 230, 0.066)', width: 0.7 },
  { stroke: 'rgba(178, 171, 236, 0.080)', width: 0.75 },
  { stroke: 'rgba(185, 178, 239, 0.180)', width: 0.8 },
  { stroke: 'rgba(196, 190, 244, 0.212)', width: 0.85 },
  { stroke: 'rgba(211, 206, 249, 0.246)', width: 0.9 },
  { stroke: 'rgba(229, 226, 254, 0.278)', width: 0.95 },
  { stroke: 'rgba(244, 242, 255, 0.300)', width: 1.05 },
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

function evalCubic(
  x0: number,
  y0: number,
  c1x: number,
  c1y: number,
  c2x: number,
  c2y: number,
  x1: number,
  y1: number,
  t: number,
): { x: number; y: number } {
  const mt = 1 - t;
  const mt2 = mt * mt;
  const t2 = t * t;
  return {
    x: mt2 * mt * x0 + 3 * mt2 * t * c1x + 3 * mt * t2 * c2x + t2 * t * x1,
    y: mt2 * mt * y0 + 3 * mt2 * t * c1y + 3 * mt * t2 * c2y + t2 * t * y1,
  };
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
  anchorRef,
  hoveredOrderSymbol,
}: {
  data?: DeskData;
  slotsData?: PickSlotsResponse;
  positions?: LiveAutoPosition[];
  symbol?: string;
  pick: (sym: string) => void;
  status?: string;
  reducedMotion: boolean;
  anchorRef?: MutableRefObject<TorusAnchorTelemetry | null>;
  hoveredOrderSymbol?: string | null;
}) {
  const panelRef = useRef<HTMLElement | null>(null);
  const stageRef = useRef<HTMLDivElement | null>(null);
  const glCanvasRef = useRef<HTMLCanvasElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const glRendererRef = useRef<TorusWebGLRenderer | null>(null);
  const labelBtnRefs = useRef<Map<string, HTMLButtonElement>>(new Map());
  const anchorsRef = useRef<Map<string, AnchorPoint>>(new Map());
  const projectedRef = useRef<Array<{ node: TorusNode; proj: TorusProjected }>>([]);
  const bucketCoordsRef = useRef<number[][]>(BUCKET_STYLES.map(() => []));
  const animStartRef = useRef<number | null>(null);
  const isVisibleRef = useRef(true);

  // Interactive 3D drag orbit offsets (smoothly damped, reset on double-click)
  const orbitRef = useRef({
    tiltOffset: 0,
    viewYOffset: 0,
    targetTiltOffset: 0,
    targetViewYOffset: 0,
    dragging: false,
    moved: false,
    lastX: 0,
    lastY: 0,
  });

  const [stageSize, setStageSize] = useState({ width: 560, height: 460 });
  const [hoveredSymbol, setHoveredSymbol] = useState<string | null>(null);
  const [linkStates, setLinkStates] = useState<LinkAnimState[]>([]);
  const [isDragging, setIsDragging] = useState(false);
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

  // Initialize WebGL renderer once when stage mounts
  useEffect(() => {
    const glCanvas = glCanvasRef.current;
    if (!glCanvas) return;
    const renderer = createTorusWebGLRenderer(glCanvas);
    glRendererRef.current = renderer;
    return () => {
      renderer?.dispose();
      glRendererRef.current = null;
    };
  }, [status, nodes.length > 0]);

  // Clear anchor telemetry when unmounted or inactive
  useEffect(() => {
    if ((status || nodes.length === 0) && anchorRef) {
      anchorRef.current = null;
    }
    return () => {
      if (anchorRef) anchorRef.current = null;
    };
  }, [anchorRef, status, nodes.length]);

  useEffect(() => {
    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    const isInitial = !hasMountedLinksRef.current;
    hasMountedLinksRef.current = true;
    setLinkStates(prev => diffTorusLinks(prev, currentLinks, now, isInitial));
  }, [currentLinks]);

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
      const flowTime = frozen ? 1.8 : elapsed * 0.00058;

      // Smoothly damp interactive 3D orbit offsets
      const orb = orbitRef.current;
      if (frozen) {
        orb.tiltOffset = 0;
        orb.viewYOffset = 0;
      } else {
        const lerp = orb.dragging ? 0.28 : 0.12;
        orb.tiltOffset += (orb.targetTiltOffset - orb.tiltOffset) * lerp;
        orb.viewYOffset += (orb.targetViewYOffset - orb.viewYOffset) * lerp;
      }

      const activeTiltX = TORUS_TILT_X_RAD + orb.tiltOffset;
      const activeViewY = TORUS_VIEW_Y_RAD + orb.viewYOffset;
      const activeViewZ = TORUS_VIEW_Z_RAD;
      const camera = computeCameraMatrix(activeTiltX, activeViewY, activeViewZ);

      const torusStageW = isBelow ? width : Math.round(width * 0.66);
      const torusAreaH = isBelow ? torusBandHeight : height;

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

      const hasWebGL = Boolean(glRendererRef.current);

      // 1) Render WebGL GPU flowing vortex streamlines & nebula dust on background canvas
      if (glRendererRef.current) {
        glRendererRef.current.render({
          width,
          height,
          dpr,
          majorR,
          minorRatio: TORUS_MINOR_RATIO,
          camDistRatio: TORUS_CAM_DIST_RATIO,
          originX,
          originY,
          yaw,
          flowTime,
          camera,
          turbulence: 0.72,
        });
      }

      // 2) Subtle radial ambient glow + dark central vortex throat depth
      const glow = ctx.createRadialGradient(
        visCx,
        visCy,
        majorR * 0.18,
        visCx,
        visCy,
        Math.max(outerHalfW, outerHalfH) * 1.38,
      );
      glow.addColorStop(0, hasWebGL ? 'rgba(130, 125, 225, 0.08)' : 'rgba(185, 178, 239, 0.11)');
      glow.addColorStop(0.55, 'rgba(92, 118, 210, 0.04)');
      glow.addColorStop(1, 'rgba(4, 6, 10, 0)');
      ctx.fillStyle = glow;
      ctx.fillRect(0, 0, torusStageW, torusAreaH);

      // Compute hole center (matches silhouette at default angles, smoothly centers during custom orbit)
      const defaultWeight = Math.exp(-(orb.tiltOffset * orb.tiltOffset + orb.viewYOffset * orb.viewYOffset) * 4);
      const holeCx = originX + SILHOUETTE.holeCenterX * majorR * defaultWeight;
      const holeCy = originY + SILHOUETTE.holeCenterY * majorR * defaultWeight;
      const holeRad = Math.max(SILHOUETTE.holeWidth, SILHOUETTE.holeHeight) * majorR * 0.54;

      // Fallback Canvas 2D torus fibres when WebGL is unavailable (jsdom / software CI)
      const buckets = bucketCoordsRef.current;
      const motes: number[] = [];
      if (!hasWebGL) {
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

        for (let b = 0; b < buckets.length; b++) buckets[b].length = 0;
        const cosYaw = Math.cos(yaw);
        const sinYaw = Math.sin(yaw);
        const { m00, m01, m02, m10, m11, m12, m20, m21, m22 } = camera;
        const cam = TORUS_CAM_DIST_RATIO;
        const maxExtent = 1 + TORUS_MINOR_RATIO;
        const invTwoExtent = 1 / (2 * maxExtent);
        const {
          count,
          cosU1, sinU1, cosV1, sinV1, ring1, z01,
          cosU2, sinU2, cosV2, sinV2, ring2, z02,
          tone,
        } = PRECOMPUTED_FIBRES;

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
        strokeBuckets(ctx, buckets, 0, 2);
      }

      // 3) Deep dark vortex core inside the torus throat (gives strong black-hole contrast)
      const holeGrad = ctx.createRadialGradient(holeCx, holeCy, holeRad * 0.08, holeCx, holeCy, holeRad * 1.15);
      holeGrad.addColorStop(0, hasWebGL ? 'rgba(3, 5, 10, 0.88)' : 'rgba(3, 5, 10, 0.94)');
      holeGrad.addColorStop(0.68, hasWebGL ? 'rgba(4, 7, 14, 0.62)' : 'rgba(5, 8, 15, 0.86)');
      holeGrad.addColorStop(1, 'rgba(6, 10, 18, 0)');
      ctx.save();
      if (!hasWebGL) {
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
      } else {
        ctx.fillStyle = holeGrad;
        ctx.beginPath();
        ctx.arc(holeCx, holeCy, holeRad * 1.15, 0, Math.PI * 2);
        ctx.fill();
      }
      ctx.restore();

      // 4) Project all contract nodes using the exact active camera & sort back-to-front
      const projectedList: Array<{ node: TorusNode; proj: TorusProjected }> = nodes.map(node => ({
        node,
        proj: projectTorusPoint(
          node.u,
          node.v,
          majorR,
          minorR,
          yaw,
          originX,
          originY,
          activeTiltX,
          activeViewY,
          activeViewZ,
        ),
      }));
      projectedList.sort((a, b) => a.proj.z - b.proj.z);
      projectedRef.current = projectedList;

      const projBySymbol = new Map<string, { node: TorusNode; proj: TorusProjected }>();
      for (const entry of projectedList) projBySymbol.set(entry.node.symbol, entry);

      // Emit live viewport anchor coordinates for cross-panel DeskOrderPulses (zero React re-renders)
      if (anchorRef && stageRef.current) {
        const sRect = stageRef.current.getBoundingClientRect();
        const nodeClients = new Map<string, { x: number; y: number; isFront: boolean }>();
        for (const { node, proj } of projectedList) {
          if (node.category === 'held' || node.category === 'pool_long' || node.category === 'pool_short') {
            nodeClients.set(node.symbol, {
              x: sRect.left + proj.x,
              y: sRect.top + proj.y,
              isFront: proj.isFront,
            });
          }
        }
        anchorRef.current = {
          active: true,
          throatClient: {
            x: sRect.left + holeCx,
            y: sRect.top + holeCy,
          },
          stageRect: {
            left: sRect.left,
            top: sRect.top,
            width: sRect.width,
            height: sRect.height,
          },
          nodeClientBySymbol: nodeClients,
        };
      }

      // Back-side contract points
      for (const { node, proj } of projectedList) {
        if (proj.isFront) continue;
        const r = Math.max(1.2, node.radius * proj.scale * 0.78);
        ctx.save();
        ctx.globalAlpha = node.category === 'other' ? 0.2 : 0.38;
        ctx.fillStyle = node.color;
        ctx.beginPath();
        ctx.arc(proj.x, proj.y, r, 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      }

      if (!hasWebGL) {
        strokeBuckets(ctx, buckets, 3, 7);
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

        if (motes.length > 0) {
          ctx.fillStyle = 'rgba(236, 233, 255, 0.28)';
          for (let k = 0; k < motes.length; k += 2) {
            ctx.fillRect(motes[k], motes[k + 1], 1.2, 1.2);
          }
        }
      }

      // 5) Smooth Bezier links from torus nodes to internal candidate labels (with traveling micro-sparks)
      const effectiveHover = hoveredSymbol ?? hoveredOrderSymbol ?? null;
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
          effectiveHover === st.item.symbol || (effectiveHover === null && symbol === st.item.symbol);
        const dimOther = effectiveHover !== null && effectiveHover !== st.item.symbol;

        let alpha = st.item.isHeld
          ? proj.isFront
            ? 0.78
            : 0.34
          : proj.isFront
            ? st.item.jevVisible
              ? 0.58
              : 0.32
            : 0.2;
        if (isActive) alpha = Math.min(1, alpha + 0.35);
        else if (dimOther) alpha *= 0.35;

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
        ctx.strokeStyle = st.item.ringColor ?? st.item.color;
        ctx.globalAlpha = alpha;
        ctx.lineWidth = st.item.isHeld
          ? isActive
            ? 2.0
            : 1.4
          : isActive
            ? 1.5
            : 0.95;
        if (isActive) {
          ctx.shadowColor = st.item.ringColor ?? st.item.color;
          ctx.shadowBlur = 8;
        }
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

        // Animated micro-pulse traveling along active / held / entering internal links
        if (!frozen && drawFraction >= 0.99 && (isActive || st.item.isHeld || i < 3)) {
          const pulseSpeed = isActive ? 0.00072 : 0.00038;
          const ptT = ((elapsed * pulseSpeed + i * 0.27) % 1 + 1) % 1;
          const pt = evalCubic(proj.x, proj.y, cp1x, cp1y, cp2x, cp2y, anchor.x, anchor.y, ptT);
          ctx.fillStyle = '#E8F1F8';
          ctx.shadowColor = st.item.ringColor ?? st.item.color;
          ctx.shadowBlur = 8;
          ctx.globalAlpha = isActive ? 0.95 : 0.72;
          ctx.beginPath();
          ctx.arc(pt.x, pt.y, isActive ? 2.3 : 1.7, 0, Math.PI * 2);
          ctx.fill();
        }
        ctx.restore();
      }

      // 6) Draw front-side contract nodes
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
        const isHighlighted = effectiveHover === node.symbol || symbol === node.symbol;
        const r =
          node.category === 'other'
            ? node.radius * (0.94 + proj.depthNorm * 0.12)
            : node.radius * (0.86 + proj.depthNorm * 0.24);

        if (
          node.category === 'held'
          || node.category === 'pool_long'
          || node.category === 'pool_short'
          || node.category === 'top_signal'
        ) {
          const haloR =
            node.category === 'held'
              ? r * 3.4
              : node.category === 'top_signal'
                ? r * 2.5
                : r * 2.8;
          const haloColor = node.ringColor ?? node.color;
          const grad = ctx.createRadialGradient(proj.x, proj.y, r * 0.2, proj.x, proj.y, haloR);
          grad.addColorStop(0, haloColor);
          grad.addColorStop(1, 'rgba(4, 6, 10, 0)');
          ctx.save();
          ctx.globalAlpha = isHighlighted ? 0.65 : node.category === 'top_signal' ? 0.32 : 0.48;
          ctx.fillStyle = grad;
          ctx.beginPath();
          ctx.arc(proj.x, proj.y, haloR, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        }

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

        ctx.save();
        ctx.globalAlpha =
          node.category === 'other'
            ? 0.58 + proj.depthNorm * 0.14
            : 0.84 + proj.depthNorm * 0.16;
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
          ctx.globalAlpha = 0.86;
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
    [
      anchorRef,
      hoveredOrderSymbol,
      hoveredSymbol,
      isBelow,
      linkStates,
      measureAnchors,
      nodes,
      stageSize,
      symbol,
      torusBandHeight,
    ],
  );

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

  const handlePointerDown = useCallback((event: ReactPointerEvent<HTMLCanvasElement>) => {
    if (event.button !== 0) return;
    const orb = orbitRef.current;
    orb.dragging = true;
    orb.moved = false;
    orb.lastX = event.clientX;
    orb.lastY = event.clientY;
    try {
      event.currentTarget.setPointerCapture(event.pointerId);
    } catch {
      // Ignore in synthetic test environments
    }
  }, []);

  const handlePointerMove = useCallback((event: ReactPointerEvent<HTMLCanvasElement>) => {
    const orb = orbitRef.current;
    if (!orb.dragging) return;
    const dx = event.clientX - orb.lastX;
    const dy = event.clientY - orb.lastY;
    if (!orb.moved && Math.hypot(dx, dy) > 4) {
      orb.moved = true;
      setIsDragging(true);
    }
    if (orb.moved) {
      orb.lastX = event.clientX;
      orb.lastY = event.clientY;
      orb.targetViewYOffset = Math.max(-0.95, Math.min(0.95, orb.targetViewYOffset + dx * 0.0065));
      orb.targetTiltOffset = Math.max(-0.75, Math.min(0.75, orb.targetTiltOffset + dy * 0.0065));
    }
  }, []);

  const handlePointerUp = useCallback(() => {
    orbitRef.current.dragging = false;
    setIsDragging(false);
  }, []);

  const handleDoubleClick = useCallback(() => {
    orbitRef.current.targetTiltOffset = 0;
    orbitRef.current.targetViewYOffset = 0;
  }, []);

  const handleCanvasMove = useCallback((event: ReactMouseEvent<HTMLCanvasElement>) => {
    if (orbitRef.current.dragging) return;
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
      if (orbitRef.current.moved) {
        orbitRef.current.moved = false;
        return;
      }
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
              ref={glCanvasRef}
              className="dn-torus-gl"
              aria-hidden="true"
            />
            <canvas
              ref={canvasRef}
              className="dn-torus-canvas"
              role="img"
              aria-label={canvasAria}
              style={{ cursor: isDragging ? 'grabbing' : hoveredNode ? 'pointer' : 'grab' }}
              onPointerDown={handlePointerDown}
              onPointerMove={handlePointerMove}
              onPointerUp={handlePointerUp}
              onPointerCancel={handlePointerUp}
              onDoubleClick={handleDoubleClick}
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
                  const isHover = hoveredSymbol === item.symbol || hoveredOrderSymbol === item.symbol;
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
