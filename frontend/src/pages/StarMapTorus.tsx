import { useCallback, useEffect, useMemo, useRef, useState, type MouseEvent as ReactMouseEvent } from 'react';
import type { LiveAutoPosition, PickSlotsResponse } from '../types';
import { livePhaseLabels } from '../signal/phase';
import { coin, multiple, starTags, type DeskData, type StarCoin } from './deskData';
import {
  buildTorusLinks,
  buildTorusNodes,
  diffTorusLinks,
  generateTorusFibres,
  hitTestTorusNodes,
  projectTorusPoint,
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

const FIBRES = generateTorusFibres();

// 8 back-to-front fibre depth/rim buckets (back side dimmer x0.4, front limb bright lavender-white).
const BUCKET_STYLES: ReadonlyArray<{ stroke: string; width: number }> = [
  { stroke: 'rgba(158, 152, 212, 0.032)', width: 0.7 }, // 0: far back
  { stroke: 'rgba(168, 162, 224, 0.042)', width: 0.75 }, // 1: mid back
  { stroke: 'rgba(180, 174, 232, 0.052)', width: 0.8 }, // 2: near back
  { stroke: 'rgba(190, 184, 238, 0.068)', width: 0.85 }, // 3: mid transition
  { stroke: 'rgba(201, 195, 242, 0.088)', width: 0.9 }, // 4: front core
  { stroke: 'rgba(212, 206, 248, 0.108)', width: 0.95 }, // 5: front mid
  { stroke: 'rgba(225, 220, 255, 0.132)', width: 1.0 }, // 6: front bright
  { stroke: 'rgba(238, 235, 255, 0.175)', width: 1.1 }, // 7: front rim sheen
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
  const labelDotRefs = useRef<Map<string, HTMLSpanElement>>(new Map());
  const anchorsRef = useRef<Map<string, AnchorPoint>>(new Map());
  const projectedRef = useRef<Array<{ node: TorusNode; proj: TorusProjected }>>([]);
  const bucketCoordsRef = useRef<number[][]>(BUCKET_STYLES.map(() => []));
  const animStartRef = useRef<number | null>(null);
  const isVisibleRef = useRef(true);

  const [stageSize, setStageSize] = useState({ width: 560, height: 420 });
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
    ? Math.min(310, Math.max(240, Math.round(stageSize.width * 0.86)))
    : stageSize.height;

  // Measure stage dimensions via ResizeObserver.
  useEffect(() => {
    const stage = stageRef.current;
    if (!stage) return;
    const measure = () => {
      const rect = stage.getBoundingClientRect();
      const w = Math.max(260, Math.round(rect.width || stage.clientWidth || 560));
      const h = Math.max(320, Math.round(rect.height || stage.clientHeight || 420));
      setStageSize(prev => (prev.width === w && prev.height === h ? prev : { width: w, height: h }));
    };
    measure();
    if (typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(measure);
    observer.observe(stage);
    return () => observer.disconnect();
  }, [status, nodes.length, currentLinks.length]);

  // Measure DOM dot anchors for Bezier link endpoints (re-run on resize or link list change).
  const measureAnchors = useCallback(() => {
    const stage = stageRef.current;
    if (!stage) return;
    const stageRect = stage.getBoundingClientRect();
    const next = new Map<string, AnchorPoint>();
    for (const [key, dotEl] of labelDotRefs.current.entries()) {
      const dotRect = dotEl.getBoundingClientRect();
      next.set(key, {
        x: dotRect.left - stageRect.left + dotRect.width * 0.5,
        y: dotRect.top - stageRect.top + dotRect.height * 0.5,
      });
    }
    anchorsRef.current = next;
  }, []);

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

  // Draw one frame of the 3D torus, fibres, nodes, and candidate Bezier links.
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

      const labelColWidth = isBelow ? 0 : Math.min(182, Math.max(164, Math.round(width * 0.27)));
      const torusAreaW = isBelow ? width : Math.max(220, width - labelColWidth);
      const torusAreaH = isBelow ? torusBandHeight : height;
      const centerX = torusAreaW * 0.5;
      const centerY = torusAreaH * 0.5;
      const majorR = Math.min(torusAreaW * 0.33, torusAreaH * 0.33);
      const minorR = majorR * TORUS_MINOR_RATIO;

      // 1) Subtle radial glow behind the torus & soft dark hole core.
      const glow = ctx.createRadialGradient(
        centerX,
        centerY,
        majorR * 0.12,
        centerX,
        centerY,
        majorR * 1.55,
      );
      glow.addColorStop(0, 'rgba(164, 156, 240, 0.14)');
      glow.addColorStop(0.38, 'rgba(46, 230, 214, 0.05)');
      glow.addColorStop(0.75, 'rgba(10, 20, 32, 0.04)');
      glow.addColorStop(1, 'rgba(4, 6, 10, 0)');
      ctx.fillStyle = glow;
      ctx.fillRect(0, 0, torusAreaW, torusAreaH);

      // 2) Bucket ~2,400 woven fibres back-to-front in O(N) without allocations.
      const buckets = bucketCoordsRef.current;
      for (let b = 0; b < buckets.length; b++) buckets[b].length = 0;

      const motes: number[] = [];
      for (let i = 0; i < FIBRES.length; i++) {
        const seg = FIBRES[i];
        const p1 = projectTorusPoint(seg.u1, seg.v1, majorR, minorR, yaw, centerX, centerY);
        const p2 = projectTorusPoint(seg.u2, seg.v2, majorR, minorR, yaw, centerX, centerY);
        const facing = (p1.facing + p2.facing) * 0.5;
        const depth = (p1.depthNorm + p2.depthNorm) * 0.5;

        let bucketIdx: number;
        if (facing <= -0.05) {
          // Back side: dimmed x0.4 so the torus hole reads clearly.
          bucketIdx = depth < 0.35 ? 0 : depth < 0.55 ? 1 : 2;
        } else {
          // Front side: rim-lit limb sheen near grazing angle (facing near 0..0.38).
          const rim = Math.pow(Math.max(0, 1 - Math.abs(facing)), 1.5);
          const lum = depth * 0.5 + rim * 0.42 + seg.tone * 0.12;
          if (lum > 0.86) bucketIdx = 7;
          else if (lum > 0.72) bucketIdx = 6;
          else if (lum > 0.58) bucketIdx = 5;
          else if (lum > 0.44) bucketIdx = 4;
          else bucketIdx = 3;

          if ((i & 7) === 0 && depth > 0.45) {
            motes.push((p1.x + p2.x) * 0.5, (p1.y + p2.y) * 0.5);
          }
        }
        buckets[bucketIdx].push(p1.x, p1.y, p2.x, p2.y);
      }

      ctx.lineCap = 'round';
      for (let b = 0; b < buckets.length; b++) {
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

      // Faint pale lavender sparkle motes along front weave vertices.
      if (motes.length > 0) {
        ctx.fillStyle = 'rgba(224, 219, 255, 0.22)';
        for (let k = 0; k < motes.length; k += 2) {
          ctx.fillRect(motes[k], motes[k + 1], 1.2, 1.2);
        }
      }

      // 3) Project all contract nodes and sort back-to-front.
      const projectedList: Array<{ node: TorusNode; proj: TorusProjected }> = nodes.map(node => ({
        node,
        proj: projectTorusPoint(node.u, node.v, majorR, minorR, yaw, centerX, centerY),
      }));
      projectedList.sort((a, b) => a.proj.z - b.proj.z);
      projectedRef.current = projectedList;

      const projBySymbol = new Map<string, { node: TorusNode; proj: TorusProjected }>();
      for (const entry of projectedList) projBySymbol.set(entry.node.symbol, entry);

      // Draw back-side contract points first (dimmed).
      for (const { node, proj } of projectedList) {
        if (proj.isFront) continue;
        const r = Math.max(1.1, node.radius * proj.scale * 0.78);
        ctx.save();
        ctx.globalAlpha = node.category === 'other' ? 0.18 : 0.34;
        ctx.fillStyle = node.color;
        ctx.beginPath();
        ctx.arc(proj.x, proj.y, r, 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      }

      // 4) Smooth Bezier candidate & held links (re-routed every frame as nodes rotate).
      const anchors = anchorsRef.current;
      for (let i = 0; i < linkStates.length; i++) {
        const st = linkStates[i];
        const entry = projBySymbol.get(st.item.symbol);
        if (!entry) continue;
        const { proj } = entry;

        const fallbackX = isBelow
          ? ((i % 2) * 0.5 + 0.25) * width
          : width - labelColWidth + 10;
        const fallbackY = isBelow
          ? torusBandHeight + 16 + Math.floor(i / 2) * 46
          : 20 + i * 24;
        const anchor = anchors.get(st.key) ?? { x: fallbackX, y: fallbackY };

        const isActive =
          hoveredSymbol === st.item.symbol || (hoveredSymbol === null && symbol === st.item.symbol);
        const dimOther = hoveredSymbol !== null && hoveredSymbol !== st.item.symbol;

        let alpha = st.item.isHeld
          ? proj.isFront
            ? 0.88
            : 0.36
          : proj.isFront
            ? st.item.jevVisible
              ? 0.66
              : 0.34
            : 0.22;
        if (isActive) alpha = Math.min(1, alpha + 0.32);
        else if (dimOther) alpha *= 0.42;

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
          const dx = Math.max(44, Math.abs(anchor.x - proj.x));
          cp1x = proj.x + dx * 0.48;
          cp1y = proj.y + (anchor.y - proj.y) * 0.08;
          cp2x = anchor.x - dx * 0.38;
          cp2y = anchor.y;
        }

        ctx.save();
        ctx.strokeStyle = st.item.color;
        ctx.globalAlpha = alpha;
        ctx.lineWidth = st.item.isHeld
          ? isActive
            ? 2.4
            : 1.7
          : isActive
            ? 2.0
            : 1.1;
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

      // 5) Draw front-side contract nodes + halos + entry pulse + selection rings.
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
        const r = node.radius * (0.86 + proj.depthNorm * 0.24);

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
          ctx.globalAlpha = isHighlighted ? 0.55 : node.category === 'top_signal' ? 0.28 : 0.42;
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
            ? 0.35 + proj.depthNorm * 0.38
            : 0.78 + proj.depthNorm * 0.22;
        ctx.fillStyle = node.color;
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
          // Subtle bright center pinpoint.
          ctx.fillStyle = '#E8F1F8';
          ctx.globalAlpha = 0.82;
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
                        ref={el => {
                          if (el) labelDotRefs.current.set(st.key, el);
                          else labelDotRefs.current.delete(st.key);
                        }}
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
