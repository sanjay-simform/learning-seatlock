import Link from 'next/link';

export function SiteHeader() {
  return (
    <header className="sticky top-0 z-30 border-b bg-background/85 backdrop-blur">
      <div className="mx-auto flex h-16 max-w-6xl items-center justify-between px-5">
        <Link href="/" className="flex items-center gap-2.5">
          <span aria-hidden className="grid size-9 place-items-center rounded-xl bg-primary text-primary-foreground">
            <svg viewBox="0 0 24 24" className="size-5" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
              <path d="M5 11V8a7 7 0 0 1 14 0v3" />
              <rect x="4" y="11" width="16" height="9" rx="3" />
            </svg>
          </span>
          <span className="font-display text-xl font-semibold tracking-tight">seatlock</span>
        </Link>
        <nav className="flex items-center gap-1 text-sm font-medium">
          <Link href="/" className="rounded-full px-4 py-2 hover:bg-accent">Events</Link>
          <Link href="/ops" className="rounded-full px-4 py-2 text-muted-foreground hover:bg-accent">Ops</Link>
        </nav>
      </div>
    </header>
  );
}
