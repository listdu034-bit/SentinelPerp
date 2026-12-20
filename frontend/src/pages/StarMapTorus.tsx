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
  angularDistance,
  buildTorusLinks,
  buildTorusNodes,
  computeCameraMatrix,
  computeDepthCue,
  computeSpikeLengthPx,
  computeTorusSilhouette,
  diffTorusLinks,
  generateHornStrands,
  hashSymbol,
  hitTestTorusNodes,
  precomputeHornStrands,
  projectTorusPoint,
  resolveAlignedTorusLayout,
  resolveNearSidePoloidalAngle,
  resolveTorusVerticalCenter,
  selectHighlightStrandIndices,
  shouldRenderOrderConduits,
  TORUS_CAM_DIST_RATIO,
  TORUS_EXIT_MS,
  TORUS_FROZEN_YAW_RAD,
  TORUS_HIGHLIGHT_BUNDLE_COUNT,
  TORUS_HIGHLIGHT_COLOR,
  TORUS_LEGEND,
  TORUS_MINOR_RATIO,
  TORUS_PULSE_MS,
  TORUS_REV_MS,
  TORUS_STRAND_COUNT,
  TORUS_STRAND_FALLBACK_COUNT,
  TORUS_TILT_X_RAD,
  TORUS_VERTICAL_CENTER_RATIO,
  TORUS_VIEW_Y_RAD,
  TORUS_VIEW_Z_RAD,
  TORUS_WOBBLE_MS,
  TORUS_WOBBLE_RAD,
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

const SILHOUETTE = computeTorusSilhouette();
const FALLBACK_STRANDS = generateHornStrands(TORUS_STRAND_FALLBACK_COUNT);
const FALLBACK_PRECOMPUTED = precomputeHornStrands(FALLBACK_STRANDS, 20, TORUS_MINOR_RATIO);
const WEBGL_HIGHLIGHT_HALF_WIDTH = (TORUS_HIGHLIGHT_BUNDLE_COUNT / TORUS_STRAND_COUNT) * Math.PI;

// Canvas 2D fallback buckets (perspective width 0.6->1.2px, alpha 0.05->0.40, pink #ff4f9a highlight)
const FALLBACK_BUCKET_STYLES: ReadonlyArray<{ stroke: string; width: number }> = [
  { stroke: 'rgba(184, 181, 224, 0.05)', width: 0.6 }, // 0: far side
  { stroke: 'rgba(198, 195, 236, 0.13)', width: 0.78 }, // 1: far-mid front
  { stroke: 'rgba(217, 214, 245, 0.25)', width: 0.98 }, // 2: mid front (#d9d6f5)
  { stroke: 'rgba(236, 234, 255, 0.39)', width: 1.2 }, // 3: near bright dome / limb
  { stroke: 'rgba(255, 79, 154, 0.14)', width: 0.7 }, // 4: highlighted back pink
  { stroke: 'rgba(255, 79, 154, 0.58)', width: 1.2 }, // 5: highlighted front pink (#ff4f9a)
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

function strokeFallbackBuckets(
  ctx: CanvasRenderingContext2D,
  buckets: number[][],
  indices: readonly number[],
): void {
  ctx.lineCap = 'round';
  for (const b of indices) {
    const coords = buckets[b];
    if (coords.length === 0) continue;
    const style = FALLBACK_BUCKET_STYLES[b];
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
  const bucketCoordsRef = useRef<number[][]>(FALLBACK_BUCKET_STYLES.map(() => []));
  const animStartRef = useRef<number | null>(null);
  const isVisibleRef = useRef(true);
  const drawFrameRef = useRef<(nowMs: number, frozen: boolean) => void>(() => {});
  const reducedMotionRef = useRef(reducedMotion);
  reducedMotionRef.current = reducedMotion;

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

  // Measure live stage & adjacent 2nd order slot card via ResizeObserver + scroll + resize, redrawing immediately in frozen mode.
  useEffect(() => {
    const stage = stageRef.current;
    if (!stage || !hasStars) return;
    let rafSync = 0;
    const measureAndSync = () => {
      const rect = stage.getBoundingClientRect();
      const w = Math.max(260, Math.round(rect.width || stage.clientWidth || 560));
      const h = Math.max(320, Math.round(rect.height || stage.clientHeight || 460));
      setStageSize(prev => (prev.width === w && prev.height === h ? prev : { width: w, height: h }));
      if (isMotionFrozen(reducedMotionRef.current)) {
        const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
        drawFrameRef.current(now, true);
      }
    };
    const scheduleSync = () => {
      if (rafSync) return;
      rafSync = window.requestAnimationFrame(() => {
        rafSync = 0;
        measureAndSync();
      });
    };
    measureAndSync();
    scheduleSync();
    window.addEventListener('resize', scheduleSync);
    window.addEventListener('scroll', scheduleSync, { passive: true, capture: true });
    if (typeof ResizeObserver === 'undefined') {
      return () => {
        if (rafSync) window.cancelAnimationFrame(rafSync);
        window.removeEventListener('resize', scheduleSync);
        window.removeEventListener('scroll', scheduleSync, { capture: true });
      };
    }
    const observer = new ResizeObserver(scheduleSync);
    observer.observe(stage);
    if (panelRef.current) observer.observe(panelRef.current);
    const gridEl = stage.closest<HTMLElement>('.dn-grid');
    const ordersEl = gridEl?.querySelector<HTMLElement>('.dn-orders');
    if (ordersEl) observer.observe(ordersEl);
    const slot2El = ordersEl?.querySelector<HTMLElement>('[data-order-slot-index="1"]');
    if (slot2El) observer.observe(slot2El);
    return () => {
      if (rafSync) window.cancelAnimationFrame(rafSync);
      window.removeEventListener('resize', scheduleSync);
      window.removeEventListener('scroll', scheduleSync, { capture: true });
      observer.disconnect();
    };
  }, [hasStars, positions?.length]);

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

      // Always read the live stage box so canvas buffer & CSS size stay 1:1 uniform (never CSS-stretched).
      const stageEl = stageRef.current;
      const liveRect = stageEl ? stageEl.getBoundingClientRect() : null;
      const measuredW =
        liveRect && liveRect.width > 0
          ? Math.round(liveRect.width)
          : stageEl?.clientWidth || stageSize.width;
      const measuredH =
        liveRect && liveRect.height > 0
          ? Math.round(liveRect.height)
          : stageEl?.clientHeight || stageSize.height;
      const width = Math.max(260, measuredW);
      const height = Math.max(320, measuredH);
      const dpr = Math.min(typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1, 2);
      const canvasW = Math.max(1, Math.round(width * dpr));
      const canvasH = Math.max(1, Math.round(height * dpr));
      if (canvas.width !== canvasW || canvas.height !== canvasH) {
        canvas.width = canvasW;
        canvas.height = canvasH;
      }
      canvas.style.width = `${width}px`;
      canvas.style.height = `${height}px`;
      if (glCanvasRef.current) {
        glCanvasRef.current.style.width = `${width}px`;
        glCanvasRef.current.style.height = `${height}px`;
      }

      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);

      if (animStartRef.current === null) animStartRef.current = nowMs;
      const elapsed = nowMs - animStartRef.current;

      // Slow spin (1 rev / 120 s) + very slight wobble; fixed static frame when frozen.
      const yaw = frozen
        ? TORUS_FROZEN_YAW_RAD
        : TORUS_FROZEN_YAW_RAD + ((elapsed % TORUS_REV_MS) / TORUS_REV_MS) * Math.PI * 2;
      const wobbleX = frozen
        ? 0
        : Math.sin((elapsed / TORUS_WOBBLE_MS) * Math.PI * 2) * TORUS_WOBBLE_RAD;
      const wobbleY = frozen
        ? 0
        : Math.cos((elapsed / (TORUS_WOBBLE_MS * 1.37)) * Math.PI * 2) * (TORUS_WOBBLE_RAD * 0.75);

      const orb = orbitRef.current;
      if (frozen) {
        orb.tiltOffset = 0;
        orb.viewYOffset = 0;
      } else {
        const lerp = orb.dragging ? 0.28 : 0.12;
        orb.tiltOffset += (orb.targetTiltOffset - orb.tiltOffset) * lerp;
        orb.viewYOffset += (orb.targetViewYOffset - orb.viewYOffset) * lerp;
      }

      const activeTiltX = TORUS_TILT_X_RAD + wobbleX + orb.tiltOffset;
      const activeViewY = TORUS_VIEW_Y_RAD + wobbleY + orb.viewYOffset;
      const activeViewZ = TORUS_VIEW_Z_RAD;
      const camera = computeCameraMatrix(activeTiltX, activeViewY, activeViewZ);

      // Compact disc (~50% height at 1440, ~68% width at 390).
      // Wide layouts (>=1100 px with OrdersPanel beside StarMap) align the TOP of the torus silhouette with the 2nd order slot card.
      const isNarrow = width < 520;
      const discW = isNarrow
        ? width * 0.68
        : Math.min(width * 0.66, Math.max(160, width - 136));
      const discH = isNarrow
        ? Math.min(height * 0.64, Math.max(160, height - 120))
        : Math.min(height * 0.50, Math.max(160, height - 136));
      const baseMajorR = Math.min(discW / SILHOUETTE.width, discH / SILHOUETTE.height);
      const visCx = width * 0.5;

      const projectAllNodes = (
        activeMajorR: number,
        activeVisCy: number,
        tentacleScale: number,
      ): {
        list: Array<{ node: TorusNode; proj: TorusProjected }>;
        originX: number;
        originY: number;
        minTopEdge: number;
      } => {
        const activeMinorR = activeMajorR * TORUS_MINOR_RATIO;
        const ox = visCx - SILHOUETTE.centerX * activeMajorR;
        const oy = activeVisCy - SILHOUETTE.centerY * activeMajorR;
        const list: Array<{ node: TorusNode; proj: TorusProjected }> = nodes.map(node => {
          const isProminent =
            node.category === 'held'
            || node.category === 'pool_long'
            || node.category === 'pool_short';
          const resolvedV = isProminent
            ? resolveNearSidePoloidalAngle(node.u, node.v, yaw, camera)
            : node.v;
          const spikeLen = computeSpikeLengthPx(node.star?.vol_x, node.category) * tentacleScale;
          return {
            node,
            proj: projectTorusPoint(
              node.u,
              resolvedV,
              activeMajorR,
              activeMinorR,
              yaw,
              ox,
              oy,
              activeTiltX,
              activeViewY,
              activeViewZ,
              spikeLen,
            ),
          };
        });
        list.sort((a, b) => a.proj.z - b.proj.z);

        let minTopEdge = activeVisCy - SILHOUETTE.height * activeMajorR * 0.5;
        for (const { node, proj } of list) {
          const cue = computeDepthCue(proj.depthNorm);
          const dotPad =
            node.category === 'held'
              ? Math.max(4.0, 5.0 * cue.dotScale) + 4
              : node.category === 'pool_long' || node.category === 'pool_short'
                ? Math.max(4.0, 4.5 * cue.dotScale) + 3.5
                : 2.0 * cue.dotScale + 2;
          const topEdge = Math.min(proj.y, proj.tipY ?? proj.y) - dotPad;
          if (topEdge < minTopEdge) minTopEdge = topEdge;
        }
        return { list, originX: ox, originY: oy, minTopEdge };
      };

      const gridEl = stageEl?.closest<HTMLElement>('.dn-grid') ?? null;
      const ordersEl = gridEl?.querySelector<HTMLElement>('.dn-orders') ?? null;
      const slot2El = ordersEl?.querySelector<HTMLElement>('[data-order-slot-index="1"]') ?? null;
      const starmapRect = panelRef.current?.getBoundingClientRect() ?? liveRect;
      const ordersRect = ordersEl?.getBoundingClientRect() ?? null;
      const viewportW = typeof window !== 'undefined' ? window.innerWidth : width;
      const canAlignToSlot2 = Boolean(
        liveRect
        && liveRect.height > 0
        && starmapRect
        && ordersRect
        && slot2El
        && shouldRenderOrderConduits(viewportW, starmapRect.right, ordersRect.left, ordersRect.width),
      );

      let majorR = baseMajorR;
      let visCy = height * TORUS_VERTICAL_CENTER_RATIO;
      let discTopY = visCy - SILHOUETTE.height * majorR * 0.5;
      let alignedSlotTopY: number | null = null;
      let projectedList: Array<{ node: TorusNode; proj: TorusProjected }>;
      let originX: number;
      let originY: number;
      let minTopTipY: number;

      if (canAlignToSlot2 && slot2El && liveRect) {
        const targetDiscTopY = slot2El.getBoundingClientRect().top - liveRect.top;
        alignedSlotTopY = targetDiscTopY;
        const tentativeVisCy = targetDiscTopY + SILHOUETTE.height * baseMajorR * 0.5;
        const firstPass = projectAllNodes(baseMajorR, tentativeVisCy, 1);
        const topOverhang = Math.max(0, targetDiscTopY - firstPass.minTopEdge);
        const aligned = resolveAlignedTorusLayout(
          height,
          baseMajorR,
          SILHOUETTE.height,
          targetDiscTopY,
          topOverhang,
        );
        majorR = aligned.majorR;
        visCy = aligned.visCy;
        discTopY = aligned.discTopY;
        if (
          aligned.majorR !== baseMajorR
          || aligned.tentacleScale !== 1
          || Math.abs(aligned.visCy - tentativeVisCy) > 0.25
        ) {
          const secondPass = projectAllNodes(aligned.majorR, aligned.visCy, aligned.tentacleScale);
          projectedList = secondPass.list;
          originX = secondPass.originX;
          originY = secondPass.originY;
          minTopTipY = secondPass.minTopEdge;
        } else {
          projectedList = firstPass.list;
          originX = firstPass.originX;
          originY = firstPass.originY;
          minTopTipY = firstPass.minTopEdge;
        }
      } else {
        const baseVisCy = height * TORUS_VERTICAL_CENTER_RATIO;
        const firstPass = projectAllNodes(baseMajorR, baseVisCy, 1);
        const maxTopExtent = Math.max(SILHOUETTE.height * baseMajorR * 0.5, baseVisCy - firstPass.minTopEdge);
        visCy = resolveTorusVerticalCenter(height, maxTopExtent);
        const dyShift = visCy - baseVisCy;
        originX = firstPass.originX;
        originY = firstPass.originY + dyShift;
        projectedList = firstPass.list;
        if (dyShift !== 0) {
          for (const item of projectedList) {
            item.proj.y += dyShift;
            if (item.proj.tipY != null) item.proj.tipY += dyShift;
          }
        }
        discTopY = visCy - SILHOUETTE.height * majorR * 0.5;
        minTopTipY = visCy - maxTopExtent;
      }
      projectedRef.current = projectedList;

      // Active highlight coin: hovered node, hovered order card, or selected coin -> pink ~30-strand bundle.
      const effectiveHover = hoveredSymbol ?? hoveredOrderSymbol ?? null;
      const highlightSym = effectiveHover ?? symbol ?? null;
      const highlightNode = highlightSym ? nodeBySymbol.get(highlightSym) : undefined;
      const highlightU = highlightNode ? highlightNode.u : null;

      // 1) Render 2,500 crisp poloidal hair strands on WebGL canvas (or fall back cleanly on context loss)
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
          camera,
          highlightU,
          highlightHalfWidth: highlightU != null ? WEBGL_HIGHLIGHT_HALF_WIDTH : 0,
        });
        if (rendered) {
          hasWebGL = true;
        } else {
          glRenderer.dispose();
          glRendererRef.current = null;
          setRendererMode('canvas');
        }
      }

      // Compute open central slit & silhouette alignment telemetry and expose on stage dataset for CI verification.
      const defaultWeight = Math.exp(-(orb.tiltOffset * orb.tiltOffset + orb.viewYOffset * orb.viewYOffset) * 4);
      const holeCx = originX + SILHOUETTE.holeCenterX * majorR * defaultWeight;
      const holeCy = originY + SILHOUETTE.holeCenterY * majorR * defaultWeight;
      if (stageRef.current) {
        stageRef.current.dataset.holeX = String(Math.round(holeCx));
        stageRef.current.dataset.holeY = String(Math.round(holeCy));
        stageRef.current.dataset.torusCy = String(Math.round(visCy));
        stageRef.current.dataset.discTopY = String(Math.round(discTopY));
        stageRef.current.dataset.topTipY = String(Math.round(minTopTipY));
        stageRef.current.dataset.aligned = alignedSlotTopY != null ? 'true' : 'false';
        if (alignedSlotTopY != null) {
          stageRef.current.dataset.alignedSlotTopY = String(Math.round(alignedSlotTopY));
        } else {
          delete stageRef.current.dataset.alignedSlotTopY;
        }
      }

      // 2) Canvas-2D fallback: 900 horn poloidal strands with normal blending + pink highlight bundle
      if (!hasWebGL) {
        const buckets = bucketCoordsRef.current;
        for (let b = 0; b < buckets.length; b++) buckets[b].length = 0;

        const cosYaw = Math.cos(yaw);
        const sinYaw = Math.sin(yaw);
        const { m00, m01, m02, m10, m11, m12, m20, m21, m22 } = camera;
        const cam = TORUS_CAM_DIST_RATIO;
        const maxExtent = 1 + TORUS_MINOR_RATIO;
        const invTwoExtent = 1 / (2 * maxExtent);
        const fallbackHiHalfW =
          highlightU != null
            ? selectHighlightStrandIndices(FALLBACK_STRANDS, highlightU, TORUS_HIGHLIGHT_BUNDLE_COUNT).halfWidth
            : 0;

        const {
          segCount,
          x1, y1, z1, nx1, ny1, nz1,
          x2, y2, z2, nx2, ny2, nz2,
          ringMid, strandU0, tone,
        } = FALLBACK_PRECOMPUTED;

        for (let i = 0; i < segCount; i++) {
          const sx1a = x1[i] * cosYaw - y1[i] * sinYaw;
          const sy1a = x1[i] * sinYaw + y1[i] * cosYaw;
          const sz1a = z1[i];
          const snx1 = nx1[i] * cosYaw - ny1[i] * sinYaw;
          const sny1 = nx1[i] * sinYaw + ny1[i] * cosYaw;
          const facing1 = m20 * snx1 + m21 * sny1 + m22 * nz1[i];

          const sx2a = x2[i] * cosYaw - y2[i] * sinYaw;
          const sy2a = x2[i] * sinYaw + y2[i] * cosYaw;
          const sz2a = z2[i];
          const snx2 = nx2[i] * cosYaw - ny2[i] * sinYaw;
          const sny2 = nx2[i] * sinYaw + ny2[i] * cosYaw;
          const facing2 = m20 * snx2 + m21 * sny2 + m22 * nz2[i];

          const facing = (facing1 + facing2) * 0.5;
          const isHi =
            highlightU != null
            && fallbackHiHalfW > 0
            && angularDistance(strandU0[i], highlightU) <= fallbackHiHalfW;

          if (!isHi && facing <= -0.04 && (i & 1) === 1) continue;

          const rx1 = m00 * sx1a + m01 * sy1a + m02 * sz1a;
          const ry1 = m10 * sx1a + m11 * sy1a + m12 * sz1a;
          const rz1 = m20 * sx1a + m21 * sy1a + m22 * sz1a;
          const sc1 = (cam / Math.max(0.6, cam - rz1)) * majorR;
          const px1 = originX + rx1 * sc1;
          const py1 = originY - ry1 * sc1;

          const rx2 = m00 * sx2a + m01 * sy2a + m02 * sz2a;
          const ry2 = m10 * sx2a + m11 * sy2a + m12 * sz2a;
          const rz2 = m20 * sx2a + m21 * sy2a + m22 * sz2a;
          const sc2 = (cam / Math.max(0.6, cam - rz2)) * majorR;
          const px2 = originX + rx2 * sc2;
          const py2 = originY - ry2 * sc2;

          let bucketIdx: number;
          if (isHi) {
            bucketIdx = facing > -0.04 ? 5 : 4;
          } else if (facing <= -0.06) {
            bucketIdx = 0;
          } else {
            const zMid = (rz1 + rz2) * 0.5;
            const xMid = (rx1 + rx2) * 0.5;
            const depth = Math.max(0, Math.min(1, (zMid + maxExtent) * invTwoExtent));
            const leftBias = Math.max(0.25, Math.min(1, (-xMid / maxExtent) * 0.42 + 0.64));
            const pinchGuard = Math.min(1, 0.42 + Math.max(0, ringMid[i] - 0.16) * 0.8);
            const rim = Math.pow(Math.max(0, 1 - Math.abs(facing)), 1.5);
            const lum = (depth * 0.45 + rim * 0.35 + tone[i] * 0.25) * leftBias * pinchGuard;
            bucketIdx = lum > 0.56 ? 3 : lum > 0.32 ? 2 : 1;
          }
          buckets[bucketIdx].push(px1, py1, px2, py2);
        }

        // Draw back -> front -> pink highlight bundle cleanly (hole shows pure panel bg; no filled blob, no crossing strands).
        strokeFallbackBuckets(ctx, buckets, [0, 1, 2, 3, 4, 5]);
      }

      // 3) Emit live viewport anchor coordinates for cross-panel DeskOrderPulses (zero React re-renders)
      if (anchorRef && stageRef.current) {
        const sRect = stageRef.current.getBoundingClientRect();
        const nodeClients = new Map<string, { x: number; y: number; isFront: boolean }>();
        for (const { node, proj } of projectedList) {
          if (node.category === 'held' || node.category === 'pool_long' || node.category === 'pool_short') {
            nodeClients.set(node.symbol, {
              x: sRect.left + (proj.tipX ?? proj.x),
              y: sRect.top + (proj.tipY ?? proj.y),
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

      // 4) Draw depth-scaled curved tentacles (18-60px, candidates/held >=36px) & tip dots
      const enteringBySym = new Map<string, number>();
      if (!frozen) {
        for (const st of linkStates) {
          if (st.mode === 'enter' && nowMs - st.startedAt < TORUS_PULSE_MS) {
            enteringBySym.set(st.item.symbol, nowMs - st.startedAt);
          }
        }
      }

      for (const { node, proj } of projectedList) {
        const tx = proj.tipX ?? proj.x;
        const ty = proj.tipY ?? proj.y;
        const cue = computeDepthCue(proj.depthNorm);
        const isHighlighted = effectiveHover === node.symbol || symbol === node.symbol;
        const isHeld = node.category === 'held';
        const isCandidate = node.category === 'pool_long' || node.category === 'pool_short';

        const dx = tx - proj.x;
        const dy = ty - proj.y;
        const segLen = Math.hypot(dx, dy);
        // Gentle quadratic outward curve per contract.
        const bendDir = (hashSymbol(node.symbol) & 1) === 0 ? 1 : -1;
        const bend = segLen * 0.16 * bendDir;
        const cpx = segLen > 0.5 ? (proj.x + tx) * 0.5 + (-dy / segLen) * bend : tx;
        const cpy = segLen > 0.5 ? (proj.y + ty) * 0.5 + (dx / segLen) * bend : ty;

        const needleColor = isHighlighted && !isHeld && !isCandidate
          ? TORUS_HIGHLIGHT_COLOR
          : isHeld
            ? (node.ringColor ?? node.color)
            : node.color;

        const farFactor = proj.isFront ? 1.0 : 0.25;
        const depthAlpha = cue.spikeAlpha * farFactor;

        // Curved outward tentacle from surface point -> tip dot
        const baseNeedleAlpha = isHighlighted
          ? 0.94
          : isHeld
            ? 0.86
            : isCandidate
              ? 0.82
              : node.category === 'top_signal'
                ? 0.74
                : node.category === 'avoid'
                  ? 0.66
                  : 0.58;
        ctx.save();
        ctx.strokeStyle = needleColor;
        ctx.globalAlpha = Math.max(0.06, baseNeedleAlpha * depthAlpha);
        ctx.lineWidth = (
          isHighlighted
            ? 1.45
            : isHeld || isCandidate
              ? 1.2
              : 0.88
        ) * (0.68 + 0.44 * proj.depthNorm);
        ctx.beginPath();
        ctx.moveTo(proj.x, proj.y);
        ctx.quadraticCurveTo(cpx, cpy, tx, ty);
        ctx.stroke();
        ctx.restore();

        // Depth-scaled tip dot (near 1.4x, far 0.6x); candidate/held keep min 4px for clickability.
        const dotR = isHeld
          ? Math.max(4.0, 5.0 * cue.dotScale)
          : isCandidate
            ? Math.max(4.0, 4.5 * cue.dotScale)
            : 2.0 * cue.dotScale;

        // Soft halo for candidate & held tip dots
        if (isHeld || isCandidate) {
          const haloR = isHeld ? dotR * 2.9 : dotR * 2.5;
          const haloColor = node.ringColor ?? node.color;
          const grad = ctx.createRadialGradient(tx, ty, dotR * 0.2, tx, ty, haloR);
          grad.addColorStop(0, haloColor);
          grad.addColorStop(1, 'rgba(4, 6, 10, 0)');
          ctx.save();
          ctx.globalAlpha = (isHighlighted ? 0.58 : 0.42) * farFactor;
          ctx.fillStyle = grad;
          ctx.beginPath();
          ctx.arc(tx, ty, haloR, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        }

        // Entry pulse ring for newly entered candidates
        const enterAge = enteringBySym.get(node.symbol);
        if (enterAge != null && proj.isFront) {
          const cycleFrac = (enterAge % 600) / 600;
          const pulseR = dotR + 2 + cycleFrac * 14;
          ctx.save();
          ctx.strokeStyle = node.ringColor ?? node.color;
          ctx.globalAlpha = (1 - cycleFrac) * 0.82;
          ctx.lineWidth = 1.3;
          ctx.beginPath();
          ctx.arc(tx, ty, pulseR, 0, Math.PI * 2);
          ctx.stroke();
          ctx.restore();
        }

        // Tip dot core
        const baseDotAlpha = isHeld || isCandidate ? 0.96 : node.category === 'other' ? 0.85 : 0.92;
        ctx.save();
        ctx.globalAlpha = Math.max(0.14, baseDotAlpha * (isHeld || isCandidate ? (proj.isFront ? 1.0 : 0.42) : depthAlpha));
        ctx.fillStyle = isHighlighted && !isHeld && !isCandidate ? TORUS_HIGHLIGHT_COLOR : node.color;
        ctx.beginPath();
        ctx.arc(tx, ty, dotR, 0, Math.PI * 2);
        ctx.fill();

        if (isHeld && node.ringColor) {
          ctx.strokeStyle = node.ringColor;
          ctx.lineWidth = 1.8;
          ctx.beginPath();
          ctx.arc(tx, ty, dotR + 1.4, 0, Math.PI * 2);
          ctx.stroke();
        } else if (isCandidate) {
          ctx.fillStyle = '#E8F1F8';
          ctx.globalAlpha = proj.isFront ? 0.85 : 0.35;
          ctx.beginPath();
          ctx.arc(tx, ty, 1.5, 0, Math.PI * 2);
          ctx.fill();
        }

        if (isHighlighted) {
          ctx.strokeStyle = TORUS_HIGHLIGHT_COLOR;
          ctx.globalAlpha = 0.95;
          ctx.lineWidth = 1.6;
          ctx.beginPath();
          ctx.arc(tx, ty, dotR + 3.5, 0, Math.PI * 2);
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
      nodeBySymbol,
      nodes,
      rendererMode,
      stageSize,
      symbol,
    ],
  );
  drawFrameRef.current = drawFrame;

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
