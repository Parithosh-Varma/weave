import { useEffect, useRef } from 'react';

// Signature header visual: nodes + links rendered on canvas. Edge color
// encodes the measured path (direct/lan iris, relay amber, local green).
// Slow pulse animation; fully static under prefers-reduced-motion.

export interface MeshNode {
  id: string;
  name: string;
  path: string;
}

export interface MeshEdge {
  a: string;
  b: string;
  path: string;
}

const AMBER = '#FFB224';
const IRIS = '#8B7CFF';
const GREEN = '#3ED598';

export function edgeColor(path: string): string {
  if (path === 'relay') return AMBER;
  if (path === 'local' || path === 'loopback') return GREEN;
  return IRIS; // direct | lan | unknown
}

export function Mesh({ nodes, edges }: { nodes: MeshNode[]; edges: MeshEdge[] }) {
  const ref = useRef<HTMLCanvasElement>(null);
  const data = useRef({ nodes, edges });
  data.current = { nodes, edges };

  useEffect(() => {
    const cv = ref.current;
    if (!cv) return;
    const ctx = cv.getContext('2d');
    if (!ctx) return;
    const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    let raf = 0;
    let t = 0;

    const draw = () => {
      const { nodes: ns, edges: es } = data.current;
      const box = cv.getBoundingClientRect();
      if (box.width === 0 || box.height === 0) return;
      const dpr = Math.min(window.devicePixelRatio || 1, 2);
      cv.width = Math.round(box.width * dpr);
      cv.height = Math.round(box.height * dpr);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      const W = box.width;
      const H = box.height;
      ctx.clearRect(0, 0, W, H);

      const n = ns.length;
      const cx = W / 2;
      const cy = H / 2;
      const rx = Math.max(40, Math.min(W * 0.36, 300));
      const ry = Math.max(24, Math.min(H * 0.3, 84));
      const pos = new Map<string, { x: number; y: number }>();
      ns.forEach((node, i) => {
        const a = (i / Math.max(n, 1)) * Math.PI * 2 - Math.PI / 2;
        pos.set(node.id, { x: cx + Math.cos(a) * rx, y: cy + Math.sin(a) * ry });
      });

      const pulse = reduce ? 0 : (Math.sin(t / 28) + 1) / 2; // slow 0..1 pulse

      es.forEach((e) => {
        const A = pos.get(e.a);
        const B = pos.get(e.b);
        if (!A || !B) return;
        ctx.strokeStyle = edgeColor(e.path);
        ctx.globalAlpha = 0.45 + pulse * 0.25;
        ctx.lineWidth = 1.2;
        ctx.setLineDash([3, 7]);
        ctx.lineDashOffset = reduce ? 0 : -t / 8;
        ctx.beginPath();
        ctx.moveTo(A.x, A.y);
        ctx.lineTo(B.x, B.y);
        ctx.stroke();
        ctx.setLineDash([]);
      });

      ctx.font = '11px ui-monospace, SFMono-Regular, Menlo, monospace';
      ns.forEach((node) => {
        const P = pos.get(node.id);
        if (!P) return;
        const ring = edgeColor(node.path || '');
        ctx.globalAlpha = 1;
        ctx.fillStyle = '#F2EFE6';
        ctx.beginPath();
        ctx.arc(P.x, P.y, 3.5, 0, 7);
        ctx.fill();
        ctx.strokeStyle = ring;
        ctx.lineWidth = 1.5;
        ctx.globalAlpha = 0.65 + pulse * 0.35;
        ctx.beginPath();
        ctx.arc(P.x, P.y, reduce ? 8 : 8 + pulse * 2, 0, 7);
        ctx.stroke();
        ctx.globalAlpha = 0.6;
        ctx.fillStyle = '#F2EFE6';
        ctx.fillText((node.name || node.id).slice(0, 18), P.x + 13, P.y + 4);
      });
      ctx.globalAlpha = 1;
    };

    draw();
    if (!reduce) {
      const frame = () => {
        t += 1;
        draw();
        raf = window.requestAnimationFrame(frame);
      };
      raf = window.requestAnimationFrame(frame);
    }
    const onResize = () => draw();
    window.addEventListener('resize', onResize);
    let ro: ResizeObserver | null = null;
    if (typeof ResizeObserver !== 'undefined' && cv.parentElement) {
      ro = new ResizeObserver(onResize);
      ro.observe(cv.parentElement);
    }
    return () => {
      window.cancelAnimationFrame(raf);
      window.removeEventListener('resize', onResize);
      ro?.disconnect();
    };
  }, []);

  return <canvas ref={ref} className="absolute inset-0 h-full w-full" aria-hidden="true" />;
}
