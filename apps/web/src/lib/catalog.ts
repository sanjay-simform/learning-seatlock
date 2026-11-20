// PRESENTATION-ONLY metadata. The backend has no catalog (titles, venues, dates, prices): a performance
// is just an id + seats. This table + a deterministic fallback give the storefront something to show.
// Prices are display values; the API never validates amountCents (known gap, see api-gateway CLAUDE.md).

export interface EventMeta {
  readonly title: string;
  readonly kind: string;
  readonly venue: string;
  readonly city: string;
  readonly when: string;
  readonly hue: number; // poster gradient hue (oklch)
}

const TITLES: readonly [string, string][] = [
  ['The Midnight Orchestra', 'Live music'],
  ['Hamlet, Reimagined', 'Theatre'],
  ['Laugh Riot Tour', 'Comedy'],
  ['Swan Lake Gala', 'Ballet'],
  ['Neon Jazz Nights', 'Live music'],
  ['The Last Magician', 'Stage show'],
];
const VENUES: readonly [string, string][] = [
  ['Royal Opera House', 'Mumbai'],
  ['Jamshed Bhabha Theatre', 'Mumbai'],
  ['Siri Fort Auditorium', 'New Delhi'],
  ['Ranga Shankara', 'Bengaluru'],
];
const SLOTS = ['Fri, 7:30 PM', 'Sat, 8:00 PM', 'Sun, 6:00 PM', 'Thu, 7:00 PM'];

const KNOWN: Record<string, EventMeta> = {
  demo: { title: 'Opening Night: Seatlock Live', kind: 'Showcase', venue: 'Royal Opera House', city: 'Mumbai', when: 'Fri, 7:30 PM', hue: 18 },
};

function hash(s: string): number {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return h >>> 0;
}

export function eventMeta(performanceId: string): EventMeta {
  const known = KNOWN[performanceId];
  if (known) return known;
  const h = hash(performanceId);
  const [title, kind] = TITLES[h % TITLES.length] as [string, string];
  const [venue, city] = VENUES[(h >>> 3) % VENUES.length] as [string, string];
  return { title, kind, venue, city, when: SLOTS[(h >>> 6) % SLOTS.length] as string, hue: h % 360 };
}

export interface Tier {
  readonly label: string;
  readonly priceCents: number;
  readonly cssVar: string; // fill
  readonly edgeVar: string; // border
}

export const TIERS: Record<string, Tier> = {
  'tier-premium': { label: 'Premium', priceCents: 450000, cssVar: '--tier-premium', edgeVar: '--tier-premium-edge' },
  'tier-standard': { label: 'Standard', priceCents: 250000, cssVar: '--tier-standard', edgeVar: '--tier-standard-edge' },
  'tier-balcony': { label: 'Balcony', priceCents: 120000, cssVar: '--tier-balcony', edgeVar: '--tier-balcony-edge' },
};

const FALLBACK_TIER: Tier = TIERS['tier-standard'] as Tier;
export const tierOf = (priceTierId: string): Tier => TIERS[priceTierId] ?? FALLBACK_TIER;

export const formatMoney = (cents: number): string =>
  new Intl.NumberFormat('en-IN', { style: 'currency', currency: 'INR', maximumFractionDigits: 0 }).format(cents / 100);

export function totalCents(seats: readonly { priceTierId: string }[]): number {
  return seats.reduce((sum, s) => sum + tierOf(s.priceTierId).priceCents, 0);
}

/** Mock PSP tokens (apps/workflow mock PSP) presented as test cards. */
export const TEST_CARDS = [
  { token: 'tok_ok', brand: 'Visa', last4: '4242', note: 'Approves instantly' },
  { token: 'tok_decline', brand: 'Mastercard', last4: '0002', note: 'Declined by bank' },
  { token: 'tok_flaky', brand: 'Visa', last4: '0341', note: 'Fails twice, then approves (retries)' },
  { token: 'tok_slow', brand: 'RuPay', last4: '1111', note: 'Approves, but slowly' },
  { token: 'tok_timeout', brand: 'Visa', last4: '9995', note: 'Never answers (payment timeout)' },
  { token: 'tok_lost', brand: 'Amex', last4: '8431', note: 'Charges, but the reply is lost (auto-refund)' },
  { token: 'tok_dup', brand: 'Visa', last4: '0077', note: 'Duplicate delivery (charged once)' },
  { token: 'tok_refund_fail', brand: 'Visa', last4: '0119', note: 'Refund fails (stuck refund + DLQ)' },
] as const;
