import { useEffect, useRef, useState, type MutableRefObject, type RefObject } from 'react';
import {
  computeConduitPulseSchedule,
  CONDUIT_MIN_VIEWPORT_PX,
  resolveConduitStartPoint,
  shouldRenderOrderConduits,
} from './starMapTorus';
import type { TorusAnchorTelemetry } from './StarMapTorus';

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

export function orderConduitColor(side: string | null, exitStatus: string | null): string {
  if (exitStatus === 'triggered') return '#FF3B6B';
  if (exitStatus === 'warning') return '#FFB020';
  if (side === 'short') return '#FF3B6B';
  return '#39FF88';
}

function hexToRgba(hex: string, alpha: number): string {
  const clean = hex.replace('#', '');
  const r = parseInt(clean.slice(0, 2), 16);
  const g = parseInt(clean.slice(2, 4), 16);
  const b = parseInt(clean.slice(4, 6), 16);
  return `rgba(${r}, ${g}, ${b}, ${alpha.toFixed(3)})`;
}

export default function DeskOrderPulses({
  gridRef,
  torusAnchorRef,
  reducedMotion,
  ordersKey,
}: {
  gridRef: RefObject<HTMLDivElement | null>;
  torusAnchorRef: MutableRefObject<TorusAnchorTelemetry | null>;
  selectedSymbol?: string;
  hoveredOrderSymbol?: string | null;
  reducedMotion: boolean;
  ordersKey: string;
}) {
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const startRef = useRef<number | null>(null);
  const isVisibleRef = useRef(true);
  const [isWideViewport, setIsWideViewport] = useState(() =>
    typeof window !== 'undefined' ? window.innerWidth >= CONDUIT_MIN_VIEWPORT_PX : false,
  );

  useEffect(() => {
    if (typeof window === 'undefined') return;
    const onResize = () => {
      setIsWideViewport(window.innerWidth >= CONDUIT_MIN_VIEWPORT_PX);
    };
    onResize();
    window.addEventListener('resize', onResize);
    return () => window.removeEventListener('resize', onResize);
  }, []);

  useEffect(() => {
    const canvas = canvasRef.current;
    const grid = gridRef.current;
    if (!canvas || !grid) return;

    if (!isWideViewport) {
      canvas.dataset.conduitsActive = 'false';
      const ctx = canvas.getContext('2d');
      if (ctx) ctx.clearRect(0, 0, canvas.width, canvas.height);
      return;
    }

    const frozen = isMotionFrozen(reducedMotion);
    if (frozen) {
      canvas.dataset.conduitsActive = 'false';
      const ctx = canvas.getContext('2d');
      if (ctx) ctx.clearRect(0, 0, canvas.width, canvas.height);
      return;
    }

    const draw = (nowMs: number) => {
      const ctx = canvas.getContext('2d');
      if (!ctx) return;

      const gridRect = grid.getBoundingClientRect();
      if (gridRect.width <= 0 || gridRect.height <= 0) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      const dpr = Math.min(typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1, 2);
      const targetW = Math.max(1, Math.round(gridRect.width * dpr));
      const targetH = Math.max(1, Math.round(gridRect.height * dpr));
      if (canvas.width !== targetW || canvas.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
      }

      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, gridRect.width, gridRect.height);

      const telemetry = torusAnchorRef.current;
      const ordersSection = grid.querySelector<HTMLElement>('.dn-orders');
      if (!telemetry || !telemetry.active || !ordersSection) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      const ordersRect = ordersSection.getBoundingClientRect();
      const starmapEl = grid.querySelector<HTMLElement>('.dn-starmap');
      const starmapRight = starmapEl
        ? starmapEl.getBoundingClientRect().right
        : telemetry.stageRect.left + telemetry.stageRect.width;
      const viewportW = typeof window !== 'undefined' ? window.innerWidth : gridRect.width;

      if (!shouldRenderOrderConduits(viewportW, starmapRight, ordersRect.left, ordersRect.width)) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      const positionTargets = Array.from(
        ordersSection.querySelectorAll<HTMLElement>('[data-order-card="position"]'),
      );
      if (positionTargets.length === 0) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      if (startRef.current === null) startRef.current = nowMs;
      const elapsed = nowMs - startRef.current;

      // Conduits are INVISIBLE at rest; only ONE appears while its pulse draws on (~1.2 s) and fades out (~0.4 s).
      const pulse = computeConduitPulseSchedule(positionTargets.length, elapsed);
      if (pulse.activeIndex < 0 || pulse.lineAlpha <= 0.005) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      const el = positionTargets[pulse.activeIndex];
      if (!el) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }
      const rect = el.getBoundingClientRect();
      if (rect.width <= 0 || rect.height <= 0) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      canvas.dataset.conduitsActive = 'true';

      // Live stage rect so scroll/resize never leaves stale conduit anchors.
      const liveStageEl = grid.querySelector<HTMLElement>('.dn-torus-stage');
      const liveStageRect = liveStageEl ? liveStageEl.getBoundingClientRect() : null;

      const sym = el.dataset.orderSymbol ?? '';
      const side = el.dataset.orderSide ?? null;
      const exitStatus = el.dataset.orderExit ?? null;
      const color = orderConduitColor(side, exitStatus);

      const start = resolveConduitStartPoint(
        sym ? telemetry.nodeClientBySymbol.get(sym) : undefined,
        telemetry.throatClient,
        telemetry.stageRect,
        liveStageRect,
        gridRect,
      );
      const sx = start.x;
      const sy = start.y;
      const farMul = start.isFront ? 1.0 : 0.48;
      const targetX = rect.left - gridRect.left + 1;
      const targetY = rect.top - gridRect.top + rect.height * 0.5;
      const cdx = Math.max(60, targetX - sx);
      const c1x = sx + cdx * 0.42;
      const c1y = sy + (targetY - sy) * 0.14;
      const c2x = targetX - cdx * 0.36;
      const c2y = targetY;

      // 1) Conduit line draws on from tip (0) to pulse.drawFraction (1), then fades out smoothly over ~0.4 s.
      const drawEnd = Math.max(0, Math.min(1, pulse.drawFraction));
      if (drawEnd > 0.005) {
        const lineSteps = Math.max(8, Math.round(drawEnd * 28));
        ctx.save();
        ctx.beginPath();
        for (let s = 0; s <= lineSteps; s++) {
          const tt = (drawEnd * s) / lineSteps;
          const pt = evalCubic(sx, sy, c1x, c1y, c2x, c2y, targetX, targetY, tt);
          if (s === 0) ctx.moveTo(pt.x, pt.y);
          else ctx.lineTo(pt.x, pt.y);
        }
        ctx.strokeStyle = color;
        ctx.globalAlpha = 0.28 * farMul * pulse.lineAlpha;
        ctx.lineWidth = 0.9;
        ctx.lineCap = 'round';
        ctx.stroke();
        ctx.restore();
      }

      // 2) Travelling glow head riding the tip of the drawing-on conduit (~1.2 s)
      if (pulse.intensity > 0.01) {
        const t0 = Math.max(0, pulse.progress - 0.18);
        const t1 = Math.min(drawEnd, pulse.progress + 0.06);
        if (t1 > t0 + 0.005) {
          const pStart = evalCubic(sx, sy, c1x, c1y, c2x, c2y, targetX, targetY, t0);
          const pEnd = evalCubic(sx, sy, c1x, c1y, c2x, c2y, targetX, targetY, t1);
          const peakAlpha = 0.58 * farMul * pulse.intensity;
          const pulseGrad = ctx.createLinearGradient(pStart.x, pStart.y, pEnd.x, pEnd.y);
          pulseGrad.addColorStop(0, hexToRgba(color, 0));
          pulseGrad.addColorStop(0.6, hexToRgba(color, peakAlpha));
          pulseGrad.addColorStop(1, hexToRgba(color, 0));

          ctx.save();
          ctx.strokeStyle = pulseGrad;
          ctx.lineWidth = 0.9 + 0.45 * pulse.intensity;
          ctx.lineCap = 'round';
          ctx.shadowColor = color;
          ctx.shadowBlur = 4 * pulse.intensity;
          ctx.beginPath();
          const steps = 14;
          for (let s = 0; s <= steps; s++) {
            const tt = t0 + ((t1 - t0) * s) / steps;
            const pt = evalCubic(sx, sy, c1x, c1y, c2x, c2y, targetX, targetY, tt);
            if (s === 0) ctx.moveTo(pt.x, pt.y);
            else ctx.lineTo(pt.x, pt.y);
          }
          ctx.stroke();
          ctx.restore();
        }
      }

      // 3) Transient arrival pin on left edge of order card (only while arriving / fading, never at rest)
      if (pulse.progress > 0.84) {
        const arriveRamp = Math.min(1, (pulse.progress - 0.84) / 0.16);
        const pinAlpha = Math.min(0.65, 0.45 * arriveRamp * farMul * pulse.lineAlpha);
        if (pinAlpha > 0.01) {
          ctx.save();
          ctx.fillStyle = color;
          ctx.globalAlpha = pinAlpha;
          ctx.beginPath();
          ctx.arc(targetX, targetY, 2.0 + 0.6 * arriveRamp * pulse.lineAlpha, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        }
      }
    };

    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    draw(now);
    const initRaf = window.requestAnimationFrame(ts => draw(ts || now));

    // Recompute anchors cleanly on resize, scroll, and container size changes.
    let pendingLayoutRaf = 0;
    const scheduleRedraw = () => {
      if (pendingLayoutRaf) return;
      pendingLayoutRaf = window.requestAnimationFrame(ts => {
        pendingLayoutRaf = 0;
        draw(ts || performance.now());
      });
    };

    const observers: ResizeObserver[] = [];
    if (typeof ResizeObserver !== 'undefined') {
      const ro = new ResizeObserver(scheduleRedraw);
      ro.observe(grid);
      const ordersEl = grid.querySelector<HTMLElement>('.dn-orders');
      const starmapEl = grid.querySelector<HTMLElement>('.dn-starmap');
      if (ordersEl) ro.observe(ordersEl);
      if (starmapEl) ro.observe(starmapEl);
      observers.push(ro);
    }

    let io: IntersectionObserver | null = null;
    if (typeof IntersectionObserver !== 'undefined') {
      io = new IntersectionObserver(
        entries => {
          isVisibleRef.current = entries.some(e => e.isIntersecting);
          if (isVisibleRef.current) scheduleRedraw();
        },
        { threshold: 0.02 },
      );
      io.observe(grid);
    }

    window.addEventListener('resize', scheduleRedraw);
    window.addEventListener('scroll', scheduleRedraw, { passive: true, capture: true });

    let rafId = 0;
    let lastDraw = now;
    const onVisibility = () => {
      if (!document.hidden && isVisibleRef.current) {
        const t = typeof performance !== 'undefined' ? performance.now() : Date.now();
        lastDraw = t;
        draw(t);
      }
    };

    const tick = (ts: number) => {
      rafId = window.requestAnimationFrame(tick);
      if (document.hidden || !isVisibleRef.current) return;
      if (ts - lastDraw < 16) return;
      lastDraw = ts;
      draw(ts);
    };
    rafId = window.requestAnimationFrame(tick);
    document.addEventListener('visibilitychange', onVisibility);

    return () => {
      window.cancelAnimationFrame(initRaf);
      if (pendingLayoutRaf) window.cancelAnimationFrame(pendingLayoutRaf);
      if (rafId) window.cancelAnimationFrame(rafId);
      for (const ro of observers) ro.disconnect();
      io?.disconnect();
      window.removeEventListener('resize', scheduleRedraw);
      window.removeEventListener('scroll', scheduleRedraw, { capture: true });
      document.removeEventListener('visibilitychange', onVisibility);
    };
  }, [gridRef, isWideViewport, ordersKey, reducedMotion, torusAnchorRef]);

  return (
    <canvas
      ref={canvasRef}
      className="dn-order-pulses"
      data-conduits-active={isWideViewport && !isMotionFrozen(reducedMotion) ? undefined : 'false'}
      style={isWideViewport ? undefined : { display: 'none' }}
      aria-hidden="true"
    />
  );
}
