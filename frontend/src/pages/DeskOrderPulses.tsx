import { useEffect, useRef, useState, type MutableRefObject, type RefObject } from 'react';
import {
  computeConduitPulseSchedule,
  CONDUIT_MIN_VIEWPORT_PX,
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
  selectedSymbol,
  hoveredOrderSymbol,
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

      const targets = Array.from(
        ordersSection.querySelectorAll<HTMLElement>('[data-order-card]'),
      );
      if (targets.length === 0) {
        canvas.dataset.conduitsActive = 'false';
        return;
      }

      canvas.dataset.conduitsActive = 'true';

      if (startRef.current === null) startRef.current = nowMs;
      const elapsed = frozen ? 0 : nowMs - startRef.current;

      // Recompute throat offset cleanly against live stage rect so scroll never produces stale spots.
      const liveStageEl = grid.querySelector<HTMLElement>('.dn-torus-stage');
      let originX = telemetry.throatClient.x - gridRect.left;
      let originY = telemetry.throatClient.y - gridRect.top;
      if (liveStageEl) {
        const liveStageRect = liveStageEl.getBoundingClientRect();
        const relX = telemetry.throatClient.x - telemetry.stageRect.left;
        const relY = telemetry.throatClient.y - telemetry.stageRect.top;
        originX = liveStageRect.left + relX - gridRect.left;
        originY = liveStageRect.top + relY - gridRect.top;
      }

      // Position cards in stable order-card DOM order for sequential 1-at-a-time pulsing (5s interval, 1.2s travel).
      const positionTargets = targets.filter(el => el.dataset.orderCard === 'position');
      const posIndexByEl = new Map<HTMLElement, number>();
      positionTargets.forEach((el, pIdx) => posIndexByEl.set(el, pIdx));

      const pulse = frozen
        ? { activeIndex: -1, progress: 0, intensity: 0 }
        : computeConduitPulseSchedule(positionTargets.length, elapsed);

      // Faint neutral emission dot inside torus throat
      const auraGrad = ctx.createRadialGradient(originX, originY, 1, originX, originY, 16);
      auraGrad.addColorStop(0, 'rgba(202, 196, 248, 0.16)');
      auraGrad.addColorStop(1, 'rgba(4, 6, 10, 0)');
      ctx.fillStyle = auraGrad;
      ctx.beginPath();
      ctx.arc(originX, originY, 16, 0, Math.PI * 2);
      ctx.fill();

      targets.forEach((el, idx) => {
        const kind = el.dataset.orderCard;
        const rect = el.getBoundingClientRect();
        if (rect.width <= 0 || rect.height <= 0) return;

        const targetX = rect.left - gridRect.left + 1;
        const targetY = rect.top - gridRect.top + rect.height * 0.5;
        const dx = Math.max(60, targetX - originX);

        if (kind === 'empty-box') {
          const armed = el.dataset.orderArmed === 'true';
          const color = armed ? '#2EE6D6' : '#8B85C6';
          const offsets = [-10, 10];
          offsets.forEach((yOff, k) => {
            const ty = targetY + yOff;
            const c1x = originX + dx * 0.44;
            const c1y = originY + (k === 0 ? -14 : 14);
            const c2x = targetX - dx * 0.34;
            const c2y = ty;

            ctx.save();
            ctx.beginPath();
            ctx.moveTo(originX, originY);
            ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, ty);
            ctx.strokeStyle = color;
            ctx.globalAlpha = armed ? 0.14 : 0.09;
            ctx.lineWidth = 0.8;
            ctx.setLineDash([3, 5]);
            ctx.stroke();
            ctx.setLineDash([]);
            ctx.restore();
          });
          return;
        }

        if (kind === 'slot-empty') {
          const c1x = originX + dx * 0.42;
          const c1y = originY + (idx - (targets.length - 1) * 0.5) * 12;
          const c2x = targetX - dx * 0.32;
          const c2y = targetY;

          ctx.save();
          ctx.beginPath();
          ctx.moveTo(originX, originY);
          ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, targetY);
          ctx.strokeStyle = 'rgba(140, 160, 179, 0.12)';
          ctx.lineWidth = 0.7;
          ctx.setLineDash([3, 5]);
          ctx.stroke();
          ctx.setLineDash([]);
          ctx.restore();
          return;
        }

        // Active order card ('position')
        const sym = el.dataset.orderSymbol ?? '';
        const side = el.dataset.orderSide ?? null;
        const exitStatus = el.dataset.orderExit ?? null;
        const color = orderConduitColor(side, exitStatus);
        const isHovered = hoveredOrderSymbol != null && hoveredOrderSymbol === sym;
        const isSelected = hoveredOrderSymbol == null && selectedSymbol === sym;
        const isHighlighted = isHovered || isSelected;
        const isDimmed = hoveredOrderSymbol != null && hoveredOrderSymbol !== sym;

        const spread = (idx - (targets.length - 1) * 0.5) * 18;
        const c1x = originX + dx * 0.44;
        const c1y = originY + spread * 0.72;
        const c2x = targetX - dx * 0.36;
        const c2y = targetY;

        // 1) Subtle inner-torus feeder arc from held coin's surface node to throat
        const nodeClient = sym ? telemetry.nodeClientBySymbol.get(sym) : undefined;
        if (nodeClient) {
          let nx = nodeClient.x - gridRect.left;
          let ny = nodeClient.y - gridRect.top;
          if (liveStageEl) {
            const liveStageRect = liveStageEl.getBoundingClientRect();
            nx = liveStageRect.left + (nodeClient.x - telemetry.stageRect.left) - gridRect.left;
            ny = liveStageRect.top + (nodeClient.y - telemetry.stageRect.top) - gridRect.top;
          }
          const midX = (nx + originX) * 0.5;
          const midY = (ny + originY) * 0.5 - 10;
          ctx.save();
          ctx.beginPath();
          ctx.moveTo(nx, ny);
          ctx.quadraticCurveTo(midX, midY, originX, originY);
          ctx.strokeStyle = color;
          ctx.globalAlpha = isHighlighted ? 0.24 : isDimmed ? 0.06 : 0.11;
          ctx.lineWidth = 0.7;
          ctx.stroke();
          ctx.restore();
        }

        // 2) Thin quiet base conduit: 0.8 CSS px, alpha ~0.16 at rest (moderate on hover, no bright glow)
        ctx.save();
        ctx.beginPath();
        ctx.moveTo(originX, originY);
        ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, targetY);
        ctx.strokeStyle = color;
        ctx.globalAlpha = isHovered ? 0.36 : isSelected ? 0.26 : isDimmed ? 0.08 : 0.16;
        ctx.lineWidth = isHovered ? 1.05 : 0.8;
        ctx.stroke();
        ctx.restore();

        // 3) Sequential soft pulse on the ONE active conduit (torus -> card over 1.2s, every 5s)
        const posIdx = posIndexByEl.get(el);
        const isPulsing =
          !frozen
          && posIdx !== undefined
          && posIdx === pulse.activeIndex
          && pulse.intensity > 0.01;
        let arrivalBoost = 0;

        if (isPulsing) {
          if (pulse.progress > 0.84) {
            arrivalBoost = ((pulse.progress - 0.84) / 0.16) * pulse.intensity;
          }
          const t0 = Math.max(0, pulse.progress - 0.18);
          const t1 = Math.min(1, pulse.progress + 0.12);
          if (t1 > t0 + 0.005) {
            const pStart = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, targetY, t0);
            const pEnd = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, targetY, t1);
            const peakAlpha = (isDimmed ? 0.22 : 0.5) * pulse.intensity;
            const pulseGrad = ctx.createLinearGradient(pStart.x, pStart.y, pEnd.x, pEnd.y);
            pulseGrad.addColorStop(0, hexToRgba(color, 0));
            pulseGrad.addColorStop(0.55, hexToRgba(color, peakAlpha));
            pulseGrad.addColorStop(1, hexToRgba(color, 0));

            ctx.save();
            ctx.strokeStyle = pulseGrad;
            ctx.lineWidth = 0.8 + 0.4 * pulse.intensity;
            ctx.lineCap = 'round';
            ctx.shadowColor = color;
            ctx.shadowBlur = 4 * pulse.intensity;
            ctx.beginPath();
            const steps = 14;
            for (let s = 0; s <= steps; s++) {
              const tt = t0 + ((t1 - t0) * s) / steps;
              const pt = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, targetY, tt);
              if (s === 0) ctx.moveTo(pt.x, pt.y);
              else ctx.lineTo(pt.x, pt.y);
            }
            ctx.stroke();
            ctx.restore();
          }
        }

        // 4) Subtle anchor pin on left edge of order card
        const pinR = (isHighlighted ? 2.2 : 1.7) + arrivalBoost * 0.7;
        ctx.save();
        ctx.fillStyle = color;
        ctx.globalAlpha = Math.min(0.65, (isHighlighted ? 0.48 : isDimmed ? 0.14 : 0.28) + arrivalBoost * 0.3);
        ctx.beginPath();
        ctx.arc(targetX, targetY, pinR, 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      });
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

    if (!frozen) {
      const tick = (ts: number) => {
        rafId = window.requestAnimationFrame(tick);
        if (document.hidden || !isVisibleRef.current) return;
        if (ts - lastDraw < 16) return;
        lastDraw = ts;
        draw(ts);
      };
      rafId = window.requestAnimationFrame(tick);
      document.addEventListener('visibilitychange', onVisibility);
    }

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
  }, [gridRef, hoveredOrderSymbol, isWideViewport, ordersKey, reducedMotion, selectedSymbol, torusAnchorRef]);

  return (
    <canvas
      ref={canvasRef}
      className="dn-order-pulses"
      data-conduits-active={isWideViewport ? undefined : 'false'}
      style={isWideViewport ? undefined : { display: 'none' }}
      aria-hidden="true"
    />
  );
}
