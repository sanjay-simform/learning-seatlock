// Integration-test helpers: spawn/health/kill pattern from
// apps/projector/test/independent-projections.integration.spec.ts (see
// .claude/rules/testing.md "Spawning a real service inside a test"). Duplicated
// on purpose: Nx tags forbid one app's test importing another app's test dir.

import { ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO_ROOT = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../..');
// The nx binary directly, not `pnpm nx` -- pnpm is not a reliable process-tree root.
const NX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/nx');

/** Computed ONCE per test process: every prefix/group/id derives from it, so a
 *  restarted service rejoins the same group instead of a fresh one. */
export const RUN_ID = process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;

export function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}

export function spawnService(project: string, env: Record<string, string>): ChildProcess {
  // Nx's recursive-task-invocation guard refuses a nested serve if NX_* leaks through.
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('NX_')));
  return spawn(NX_BIN, ['run', `${project}:serve`], {
    cwd: REPO_ROOT,
    env: { ...clean, KAFKA_BROKERS: brokers(), ...env },
    stdio: 'ignore',
    detached: true, // own process group: nx's serve executor spawns a nested worker
  });
}

/** SIGKILL the whole process group and wait for the top-level process to exit. */
export function killGroup(proc: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!proc?.pid || proc.exitCode !== null || proc.signalCode !== null) {
      resolve();
      return;
    }
    proc.once('exit', () => resolve());
    try {
      process.kill(-proc.pid, 'SIGKILL');
    } catch {
      resolve(); // already gone
    }
  });
}

/** Polls `fn` until it returns a value other than undefined, or throws at the deadline. */
export async function waitFor<T>(
  fn: () => T | undefined | Promise<T | undefined>,
  timeoutMs: number,
  what: string,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs}ms waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 250));
  }
}

export async function health(port: number): Promise<Record<string, unknown> | undefined> {
  try {
    const res = await fetch(`http://localhost:${port}/health`);
    return res.ok ? ((await res.json()) as Record<string, unknown>) : undefined;
  } catch {
    return undefined;
  }
}
