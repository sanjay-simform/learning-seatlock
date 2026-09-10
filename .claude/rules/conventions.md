# Conventions

## Layout

```
apps/
  api-gateway/  seat-writer/  projector/  workflow/  realtime-gateway/   # NestJS
  telemetry/                                                            # Go
  web/                                                                  # Next.js
libs/
  contracts/    # protobuf + generated TS/Go — no logic
  domain/       # aggregates, pure. no infra imports
  messaging/    # the only place broker clients exist
  logging/      # pino + correlation context
  persistence/  # TypeORM entities, migrations, repositories
tools/
  x/            # the ./x CLI implementation
  k6/           # load scenarios
proto/          # .proto sources + buf.yaml
```

Every app and lib gets its own `CLAUDE.md`: responsibility, topics/queues owned, boundaries,
key files, gotchas. Keep it under 30 lines. It is loaded whenever a session touches that directory.

## Nx tags (enforced by `@nx/enforce-module-boundaries`)

| Tag | May depend on |
|---|---|
| `type:app` | `type:domain`, `type:infra`, `type:contracts`, `type:util` |
| `type:domain` | `type:contracts`, `type:util` — **never** `type:infra` |
| `type:infra` | `type:domain`, `type:infra`, `type:contracts`, `type:util` |
| `type:contracts` | nothing |
| `type:util` | nothing |

`type:infra` depending on `type:domain` is the ports-and-adapters direction: an adapter
(e.g. `libs/seat-map-codec`) translates wire types to domain types, so it must see both —
the domain lib itself still never imports infra. Infra may also depend on sibling infra libs
(e.g. a codec lib calling `libs/messaging`'s envelope helpers).

Apps never import other apps.

## TypeScript

- `strict: true`, `noUncheckedIndexedAccess: true`. No `any` — use `unknown` + a narrowing guard.
- No default exports (breaks rename refactors and grep-ability).
- Errors: throw typed domain errors from `libs/domain`; map to HTTP only in `api-gateway`.
- Validate at boundaries with `class-validator` DTOs (HTTP) and protobuf decode (messages).
  Trust nothing that crossed a process edge.
- Async: no floating promises. Every `catch` either handles or rethrows — never swallows.

## Go (`apps/telemetry`)

Standard layout, `cmd/` + `internal/`. Errors wrapped with `%w`. Context on every blocking call.
No global state. `gofmt` + `go vet` clean.

## Logging

pino, one JSON object per line, to `logs/<service>.jsonl` and stdout.
Mandatory fields: `time`, `level`, `service`, `msg`, `correlationId`, `causationId`.
Never log payloads containing PII or tokens. Never log at `info` inside a hot loop.

## Commits

Conventional commits, scoped by Nx project: `feat(seat-writer): restore state on assignment`.
One phase = one branch (`phase/2-write-hardening`). No CI, so run `./x check` before committing.
