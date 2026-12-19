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
  type TorusLinkItem,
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

// Canvas 2D fallback buckets (used automatically when WebGL is unavailable or context is lost)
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

function formatTooltip(
  item: StarCoin | undefined,
  fallbackSym: string,
  fallbackPhase?: string,
  linkItem?: TorusLinkItem,
): string {
  const head = linkItem?.label ?? coin(item?.symbol ?? fallbackSym);
  if (!item) {
    return `${head}${fallbackPhase ? ` · ${fallbackPhase}` : ''}`;
  }
  const tags = starTags(item);
  const tagSegment = linkItem ? '' : ` · ${tags.join(' / ')}`;
  return `${head} · ${livePhaseLabels[item.live_phase]}${tagSegment} · 1h 成交 ${item.vol_x != null ? multiple(item.vol_x, 1) : '—'}`;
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
  const [rendererMode, setRendererMode] = useState<'webgl' | 'canvas'>('canvas');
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
  const linkBySymbol = useMemo(() => {
    const map = new Map<string, TorusLinkItem>();
    for (const item of currentLinks) {
      if (!map.has(item.symbol)) map.set(item.symbol, item);
    }
    return map;
  }, [currentLinks]);

  const hasStars = Boolean(!status && data?.stars.length);

  // Initialize WebGL renderer & attach webglcontextlost/restored handlers with automatic Canvas-2D fallback.
  useEffect(() => {
    const glCanvas = glCanvasRef.current;
    if (!glCanvas || !hasStars) {
      glRendererRef.current?.dispose();
      glRendererRef.current = null;
      setRendererMode('canvas');
      return;
    }

    const initWebGL = () => {
      glRendererRef.current?.dispose();
      const renderer = createTorusWebGLRenderer(glCanvas);
      glRendererRef.current = renderer;
      setRendererMode(renderer ? 'webgl' : 'canvas');
    };

    initWebGL();

    const onContextLost = (event: Event) => {
      event.preventDefault();
      glRendererRef.current?.dispose();
      glRendererRef.current = null;
      setRendererMode('canvas');
    };

    const onContextRestored = () => {
      initWebGL();
    };

    glCanvas.addEventListener('webglcontextlost', onContextLost);
    glCanvas.addEventListener('webglcontextrestored', onContextRestored);

    return () => {
      glCanvas.removeEventListener('webglcontextlost', onContextLost);
      glCanvas.removeEventListener('webglcontextrestored', onContextRestored);
      glRendererRef.current?.dispose();
      glRendererRef.current = null;
    };
  }, [hasStars]);

  // Clear anchor telemetry when unmounted or inactive
  useEffect(() => {
    if (!hasStars && anchorRef) {
      anchorRef.current = null;
    }
    return () => {
      if (anchorRef) anchorRef.current = null;
    };
  }, [anchorRef, hasStars]);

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

  // Measure full-width stage dimensions via ResizeObserver.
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

      // Full-panel centered torus: ~80% stage width on desktop, ~92% on narrow/390px viewports.
      const isNarrow = width < 520;
      const widthFill = isNarrow ? 0.92 : 0.8;
      const heightFill = isNarrow ? 0.92 : 0.88;
      const majorR = Math.min(
        (width * widthFill) / SILHOUETTE.width,
        (height * heightFill) / SILHOUETTE.height,
      );
      const minorR = majorR * TORUS_MINOR_RATIO;
      const visCx = width * 0.5;
      const visCy = height * 0.5;
      const originX = visCx - SILHOUETTE.centerX * majorR;
      const originY = visCy - SILHOUETTE.centerY * majorR;
      const outerHalfW = (SILHOUETTE.width * majorR) * 0.5;
      const outerHalfH = (SILHOUETTE.height * majorR) * 0.5;

      // 1) Render WebGL GPU flowing vortex streamlines & nebula dust (fall back cleanly if context lost)
      let hasWebGL = false;
      const glRenderer = glRendererRef.current;
      if (glRenderer) {
        const rendered = glRenderer.render({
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
        if (rendered) {
          hasWebGL = true;
        } else {
          glRenderer.dispose();
          glRendererRef.current = null;
          setRendererMode('canvas');
        }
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
      ctx.fillRect(0, 0, width, height);

      // Compute hole center (matches silhouette at default angles, smoothly centers during custom orbit)
      const defaultWeight = Math.exp(-(orb.tiltOffset * orb.tiltOffset + orb.viewYOffset * orb.viewYOffset) * 4);
      const holeCx = originX + SILHOUETTE.holeCenterX * majorR * defaultWeight;
      const holeCy = originY + SILHOUETTE.holeCenterY * majorR * defaultWeight;
      const holeRad = Math.max(SILHOUETTE.holeWidth, SILHOUETTE.holeHeight) * majorR * 0.54;

      // Fallback Canvas 2D torus fibres when WebGL is unavailable or lost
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

      // 3) Deep dark vortex core inside the torus throat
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

      // 5) Draw front-side contract nodes
      const effectiveHover = hoveredSymbol ?? hoveredOrderSymbol ?? null;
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
      linkStates,
      nodes,
      rendererMode,
      stageSize,
      symbol,
    ],
  );

  useEffect(() => {
    if (!hasStars) return;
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
  }, [drawFrame, hasStars, reducedMotion]);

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
  const hoveredLink = hoveredSymbol ? linkBySymbol.get(hoveredSymbol) : undefined;
  const srLinks = linkStates.filter(st => st.mode !== 'exit');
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
            className="dn-torus-stage"
            data-renderer={rendererMode}
          >
            {hoveredNode && (
              <div className="dn-star-tooltip">
                {formatTooltip(
                  hoveredNode.star,
                  hoveredNode.symbol,
                  livePhaseLabels[hoveredNode.phase],
                  hoveredLink,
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
            {srLinks.length > 0 && (
              <div
                className="dn-sr-only"
                role="group"
                aria-label="星图候选连线"
              >
                {srLinks.map(st => {
                  const item = st.item;
                  return (
                    <button
                      key={st.key}
                      type="button"
                      aria-pressed={item.symbol === symbol}
                      onClick={() => pick(item.symbol)}
                      onFocus={() => setHoveredSymbol(item.symbol)}
                      onBlur={() => setHoveredSymbol(cur => (cur === item.symbol ? null : cur))}
                    >
                      {item.label}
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
