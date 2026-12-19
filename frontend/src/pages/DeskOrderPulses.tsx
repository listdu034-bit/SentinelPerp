import { useEffect, useRef, type MutableRefObject, type RefObject } from 'react';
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

function orderConduitColor(side: string | null, exitStatus: string | null): string {
  if (exitStatus === 'triggered') return '#FF3B6B';
  if (exitStatus === 'warning') return '#FFB020';
  if (side === 'short') return '#FF3B6B';
  return '#39FF88';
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

  useEffect(() => {
    const canvas = canvasRef.current;
    const grid = gridRef.current;
    if (!canvas || !grid) return;

    const frozen = isMotionFrozen(reducedMotion);

    const draw = (nowMs: number) => {
      const ctx = canvas.getContext('2d');
      if (!ctx) return;

      const gridRect = grid.getBoundingClientRect();
      if (gridRect.width <= 0 || gridRect.height <= 0) return;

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
      if (!telemetry || !telemetry.active) return;

      const ordersSection = grid.querySelector<HTMLElement>('.dn-orders');
      if (!ordersSection) return;
      const ordersRect = ordersSection.getBoundingClientRect();

      // Only draw cross-panel conduits on desktop where OrdersPanel sits to the right of StarMapTorus
      const starmapRight = telemetry.stageRect.left + telemetry.stageRect.width;
      if (ordersRect.width <= 0 || ordersRect.left < starmapRight - 24) return;

      const targets = Array.from(
        ordersSection.querySelectorAll<HTMLElement>('[data-order-card]'),
      );
      if (targets.length === 0) return;

      if (startRef.current === null) startRef.current = nowMs;
      const elapsed = frozen ? 2400 : nowMs - startRef.current;

      const originX = telemetry.throatClient.x - gridRect.left;
      const originY = telemetry.throatClient.y - gridRect.top;

      // Subtle glowing emission aura inside the torus dark vortex throat
      const hasPositions = targets.some(el => el.dataset.orderCard === 'position');
      const auraGrad = ctx.createRadialGradient(originX, originY, 1, originX, originY, 24);
      auraGrad.addColorStop(0, hasPositions ? 'rgba(232, 241, 248, 0.34)' : 'rgba(46, 230, 214, 0.22)');
      auraGrad.addColorStop(0.55, hasPositions ? 'rgba(185, 178, 239, 0.14)' : 'rgba(46, 230, 214, 0.08)');
      auraGrad.addColorStop(1, 'rgba(4, 6, 10, 0)');
      ctx.fillStyle = auraGrad;
      ctx.beginPath();
      ctx.arc(originX, originY, 24, 0, Math.PI * 2);
      ctx.fill();

      targets.forEach((el, idx) => {
        const kind = el.dataset.orderCard;
        const rect = el.getBoundingClientRect();
        if (rect.width <= 0 || rect.height <= 0) return;

        const targetX = rect.left - gridRect.left + 1;
        const targetY = rect.top - gridRect.top + rect.height * 0.5;
        const dx = Math.max(60, targetX - originX);

        if (kind === 'empty-box') {
          // Draw 2 sleek converging standby radar filaments when flat (空仓观望)
          const armed = el.dataset.orderArmed === 'true';
          const color = armed ? '#2EE6D6' : '#8B85C6';
          const offsets = [-12, 12];
          offsets.forEach((yOff, k) => {
            const ty = targetY + yOff;
            const c1x = originX + dx * 0.44;
            const c1y = originY + (k === 0 ? -18 : 18);
            const c2x = targetX - dx * 0.34;
            const c2y = ty;

            ctx.save();
            ctx.beginPath();
            ctx.moveTo(originX, originY);
            ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, ty);
            ctx.strokeStyle = color;
            ctx.globalAlpha = armed ? 0.34 : 0.2;
            ctx.lineWidth = armed ? 1.25 : 1.0;
            ctx.setLineDash([4, 4]);
            ctx.stroke();
            ctx.setLineDash([]);

            if (!frozen && armed) {
              const t = ((elapsed * 0.00034 + k * 0.5) % 1 + 1) % 1;
              const pt = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, ty, t);
              ctx.fillStyle = '#E8F1F8';
              ctx.shadowColor = color;
              ctx.shadowBlur = 10;
              ctx.globalAlpha = 0.78;
              ctx.beginPath();
              ctx.arc(pt.x, pt.y, 2.1, 0, Math.PI * 2);
              ctx.fill();
            }
            ctx.restore();
          });
          return;
        }

        if (kind === 'slot-empty') {
          // Subtle translucent standby conduit for open empty slot
          const c1x = originX + dx * 0.42;
          const c1y = originY + (idx - (targets.length - 1) * 0.5) * 14;
          const c2x = targetX - dx * 0.32;
          const c2y = targetY;

          ctx.save();
          ctx.beginPath();
          ctx.moveTo(originX, originY);
          ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, targetY);
          ctx.strokeStyle = 'rgba(140, 160, 179, 0.22)';
          ctx.lineWidth = 1.0;
          ctx.setLineDash([3, 5]);
          ctx.stroke();
          ctx.setLineDash([]);

          ctx.fillStyle = 'rgba(140, 160, 179, 0.45)';
          ctx.beginPath();
          ctx.arc(targetX, targetY, 2.2, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
          return;
        }

        // Active order card ('position')
        const sym = el.dataset.orderSymbol ?? '';
        const side = el.dataset.orderSide ?? null;
        const exitStatus = el.dataset.orderExit ?? null;
        const color = orderConduitColor(side, exitStatus);
        const isHighlighted =
          (hoveredOrderSymbol != null && hoveredOrderSymbol === sym)
          || (hoveredOrderSymbol == null && selectedSymbol === sym);
        const isDimmed = hoveredOrderSymbol != null && hoveredOrderSymbol !== sym;

        const spread = (idx - (targets.length - 1) * 0.5) * 20;
        const c1x = originX + dx * 0.44;
        const c1y = originY + spread * 0.75;
        const c2x = targetX - dx * 0.36;
        const c2y = targetY;

        // 1) Optional inner-torus feeder arc from held coin's 3D surface node into the central throat
        const nodeClient = sym ? telemetry.nodeClientBySymbol.get(sym) : undefined;
        if (nodeClient) {
          const nx = nodeClient.x - gridRect.left;
          const ny = nodeClient.y - gridRect.top;
          const midX = (nx + originX) * 0.5;
          const midY = (ny + originY) * 0.5 - 12;
          ctx.save();
          ctx.beginPath();
          ctx.moveTo(nx, ny);
          ctx.quadraticCurveTo(midX, midY, originX, originY);
          ctx.strokeStyle = color;
          ctx.globalAlpha = isHighlighted ? 0.58 : isDimmed ? 0.14 : 0.32;
          ctx.lineWidth = isHighlighted ? 1.4 : 1.0;
          ctx.stroke();
          ctx.restore();
        }

        // 2) Main glowing Bezier conduit from torus throat -> left border of right-hand order card
        ctx.save();
        ctx.beginPath();
        ctx.moveTo(originX, originY);
        ctx.bezierCurveTo(c1x, c1y, c2x, c2y, targetX, targetY);

        // Soft outer bloom stroke
        ctx.strokeStyle = color;
        ctx.shadowColor = color;
        ctx.shadowBlur = isHighlighted ? 16 : 9;
        ctx.globalAlpha = isHighlighted ? 0.46 : isDimmed ? 0.12 : 0.28;
        ctx.lineWidth = isHighlighted ? 4.2 : 2.8;
        ctx.stroke();

        // Crisp inner energy wire
        ctx.shadowBlur = isHighlighted ? 10 : 5;
        ctx.globalAlpha = isHighlighted ? 0.96 : isDimmed ? 0.28 : 0.76;
        ctx.lineWidth = isHighlighted ? 2.0 : 1.35;
        ctx.stroke();
        ctx.restore();

        // 3) Luminous traveling comet energy pulses racing into the order card
        const pulseSpeed =
          exitStatus === 'triggered'
            ? 0.00095
            : isHighlighted
              ? 0.00078
              : 0.00052;
        const pulseCount = isHighlighted || exitStatus === 'triggered' ? 3 : 2;
        let impactBoost = 0;

        if (!frozen) {
          for (let p = 0; p < pulseCount; p++) {
            const phase = (elapsed * pulseSpeed + idx * 0.29 + p / pulseCount) % 1;
            if (phase > 0.86) {
              impactBoost = Math.max(impactBoost, (phase - 0.86) / 0.14);
            }
            const tailSteps = 6;
            for (let s = 0; s < tailSteps; s++) {
              const st = Math.max(0, phase - s * 0.018);
              const pt = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, targetY, st);
              const frac = 1 - s / tailSteps;
              ctx.save();
              ctx.beginPath();
              ctx.fillStyle = s === 0 ? '#FFFFFF' : color;
              ctx.shadowColor = color;
              ctx.shadowBlur = s === 0 ? 14 : 7;
              ctx.globalAlpha = (isDimmed ? 0.35 : 0.96) * frac;
              ctx.arc(pt.x, pt.y, (isHighlighted ? 3.2 : 2.6) * frac, 0, Math.PI * 2);
              ctx.fill();
              ctx.restore();
            }
          }
        } else {
          // Crisp static pulse bead at midpoint when motion is frozen (reducedMotion / CI)
          const pt = evalCubic(originX, originY, c1x, c1y, c2x, c2y, targetX, targetY, 0.58);
          ctx.save();
          ctx.fillStyle = '#FFFFFF';
          ctx.shadowColor = color;
          ctx.shadowBlur = 10;
          ctx.beginPath();
          ctx.arc(pt.x, pt.y, 2.6, 0, Math.PI * 2);
          ctx.fill();
          ctx.restore();
        }

        // 4) Glowing anchor terminal pin on the left edge of the order card
        const pinR = (isHighlighted ? 3.6 : 3.0) + impactBoost * 1.4;
        ctx.save();
        ctx.fillStyle = color;
        ctx.shadowColor = color;
        ctx.shadowBlur = 10 + impactBoost * 10;
        ctx.globalAlpha = isDimmed ? 0.4 : 0.95;
        ctx.beginPath();
        ctx.arc(targetX, targetY, pinR, 0, Math.PI * 2);
        ctx.fill();

        ctx.fillStyle = '#FFFFFF';
        ctx.globalAlpha = isDimmed ? 0.45 : 0.92;
        ctx.beginPath();
        ctx.arc(targetX, targetY, Math.max(1.2, pinR * 0.42), 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      });
    };

    const now = typeof performance !== 'undefined' ? performance.now() : Date.now();
    // Draw once on next animation frame so StarMapTorus has populated torusAnchorRef
    let initRaf = window.requestAnimationFrame(ts => draw(ts || now));
    if (frozen) {
      const onResize = () => draw(performance.now());
      window.addEventListener('resize', onResize);
      return () => {
        window.cancelAnimationFrame(initRaf);
        window.removeEventListener('resize', onResize);
      };
    }

    let rafId = 0;
    let lastDraw = now;
    const tick = (ts: number) => {
      rafId = window.requestAnimationFrame(tick);
      if (document.hidden) return;
      if (ts - lastDraw < 16) return;
      lastDraw = ts;
      draw(ts);
    };
    rafId = window.requestAnimationFrame(tick);

    return () => {
      window.cancelAnimationFrame(initRaf);
      window.cancelAnimationFrame(rafId);
    };
  }, [gridRef, hoveredOrderSymbol, ordersKey, reducedMotion, selectedSymbol, torusAnchorRef]);

  return (
    <canvas
      ref={canvasRef}
      className="dn-order-pulses"
      aria-hidden="true"
    />
  );
}
