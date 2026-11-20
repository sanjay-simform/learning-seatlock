import type { EventMeta } from '@/lib/catalog';
import { cn } from '@/lib/utils';

/** Generated poster: soft two-stop gradient from the event hue + a stage-curtain motif. No external images. */
export function Poster({ meta, className }: { meta: EventMeta; className?: string }) {
  const a = `oklch(0.9 0.06 ${meta.hue})`;
  const b = `oklch(0.8 0.1 ${(meta.hue + 50) % 360})`;
  return (
    <div
      aria-hidden
      className={cn('relative overflow-hidden', className)}
      style={{ background: `linear-gradient(150deg, ${a}, ${b})` }}
    >
      <svg viewBox="0 0 200 120" className="absolute inset-x-0 bottom-0 w-full opacity-60" preserveAspectRatio="none">
        <path d="M0 120V70q50-40 100-40t100 40v50z" fill={`oklch(0.99 0.01 ${meta.hue})`} opacity="0.55" />
        <path d="M0 120V92q50-30 100-30t100 30v28z" fill={`oklch(0.99 0.01 ${meta.hue})`} opacity="0.7" />
      </svg>
      <span className="absolute left-4 top-4 rounded-full bg-white/70 px-3 py-1 text-xs font-medium text-foreground/80">
        {meta.kind}
      </span>
    </div>
  );
}
