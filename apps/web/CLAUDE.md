# web (Next.js, :4200)

Storefront + ops UI over the real APIs. Run: `cd apps/web && ../../node_modules/.bin/next dev -p 4200` (plain `nx run web:dev` binds :3000 = api-gateway's port).

## Pages
- `/` event cards (`GET /performances`, 5s refresh; hides `local-|smoke-|perf-` e2e fixtures behind a toggle)
- `/performances/[id]` live seat map (socket snapshot/delta), hold + countdown, waiting-room panel, test-card checkout
- `/orders/[orderId]` saga tracker (polls `GET /orders/:id` until a final status; `lib/order-view.ts` maps statuses)
- `/ops` bot-score lookup (own session prefilled) + cancel performance. Unauthenticated, like the API routes.

## Things to know
- Presentation metadata (titles, venues, tier prices, poster hue) is **fake**, derived from `performanceId` in `lib/catalog.ts`. No backend catalog exists. Prices are never validated server-side.
- Hold POST is 202; success is inferred when the seats turn HELD (8s timeout otherwise). A lost race is indistinguishable from someone else's hold. "Choose different seats" cannot release a hold (no CancelHold command): seats free at TTL.
- Hold countdown is client-side from the POST time; keep `NEXT_PUBLIC_HOLD_TTL_SECONDS` = gateway `HOLD_TTL_SECONDS`.
- Telemetry: browser posts `/telemetry/events`; `next.config.js` rewrites to the Go ingest (:3005), which has no CORS. Needs `KAFKA_BROKERS`+`POSTGRES_URL` env to start (`.env.example` values; no `.env` exists).
- Waiting room: panel shows on a hold 401 (gate on) or via "Busy?" link. Gate-on 401 path is NOT verified in a browser.
- Palette: tokens in `global.css` (cream/plum/coral + tier pastels). Held seats are hatched, not colour-only.
- Not done: no auth, no mobile-viewport verification, no component/e2e browser tests (pure helpers only).
