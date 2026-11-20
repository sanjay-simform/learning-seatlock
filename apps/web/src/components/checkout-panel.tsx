'use client';

import { useState } from 'react';
import { useRouter } from 'next/navigation';
import { CreditCard, Loader2 } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { createOrder } from '@/lib/api';
import { formatMoney, TEST_CARDS } from '@/lib/catalog';
import { clearHold } from '@/lib/session';
import { cn } from '@/lib/utils';

interface Props {
  performanceId: string;
  holdId: string;
  amountCents: number;
}

/** Payment against the mock PSP. Each "card" is a PSP token that triggers a different failure mode. */
export function CheckoutPanel({ performanceId, holdId, amountCents }: Props) {
  const router = useRouter();
  const [token, setToken] = useState<string>(TEST_CARDS[0].token);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | undefined>();

  async function pay() {
    setBusy(true);
    setErr(undefined);
    try {
      const { orderId } = await createOrder(performanceId, { holdId, paymentToken: token, amountCents });
      clearHold();
      router.push(`/orders/${orderId}`);
    } catch (e) {
      setErr(e instanceof Error ? e.message : 'payment could not start');
      setBusy(false);
    }
  }

  return (
    <fieldset className="space-y-2" disabled={busy}>
      <legend className="mb-1 flex items-center gap-2 text-sm font-semibold"><CreditCard className="size-4" /> Pay with a test card</legend>
      <div className="max-h-56 space-y-1.5 overflow-y-auto pr-1">
        {TEST_CARDS.map((c) => (
          <label
            key={c.token}
            className={cn(
              'flex cursor-pointer items-center gap-3 rounded-lg border p-2.5 text-sm transition',
              token === c.token ? 'border-primary bg-primary-soft/60' : 'hover:bg-accent/60',
            )}
          >
            <input type="radio" name="card" className="accent-[var(--primary)]" checked={token === c.token} onChange={() => setToken(c.token)} />
            <span className="flex-1">
              <span className="font-medium">{c.brand} •••• {c.last4}</span>
              <span className="block text-xs text-muted-foreground">{c.note}</span>
            </span>
          </label>
        ))}
      </div>
      <Button size="lg" className="w-full" onClick={() => void pay()} disabled={busy}>
        {busy ? <Loader2 className="animate-spin" /> : null} Pay {formatMoney(amountCents)}
      </Button>
      {err && <p role="alert" className="text-sm text-destructive">{err}</p>}
    </fieldset>
  );
}
