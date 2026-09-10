import Link from 'next/link';

export default function Home() {
  return (
    <main className="mx-auto flex max-w-2xl flex-col gap-4 px-4 py-10">
      <h1 className="text-xl font-semibold">seatlock</h1>
      <p className="text-sm text-muted-foreground">
        Seed a performance with{' '}
        <code className="rounded bg-muted px-1 py-0.5">
          tsx tools/scripts/src/seed-performance.ts &lt;id&gt;
        </code>
        , then open its seat map:
      </p>
      <Link href="/performances/demo" className="text-primary underline underline-offset-4">
        /performances/demo
      </Link>
    </main>
  );
}
