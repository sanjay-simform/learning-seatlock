import { runAggregator, runAnomaly } from './consumers.js';
import { fatal } from './shared.js';
import { runSim } from './sim.js';
import { runUi } from './ui.js';

const roles: Record<string, () => Promise<void>> = { sim: runSim, aggregator: runAggregator, anomaly: runAnomaly, ui: runUi };
const run = roles[process.argv[2] ?? ''];
if (!run) fatal(`usage: tsx src/main.ts ${Object.keys(roles).join('|')}`);
run().catch((e: unknown) => fatal('role failed', e));
