import { type Control, EX_PINGS, connect, onControl, publishOut, sleep } from './shared.js';
import { SHARDS, VEHICLES, makeVehicle, shardOf, stepVehicle } from './logic.js';

const TICK_MS = 50;

export async function runSim(): Promise<void> {
  const { ch, confirm } = await connect();
  let rate = 1000;
  let burstUntil = 0;
  await onControl(ch, (c: Control) => {
    if (c.rate !== undefined) rate = Math.min(20_000, Math.max(100, c.rate));
    if (c.burst) burstUntil = Date.now() + 5000;
  });

  const now0 = Date.now();
  const fleet = Array.from({ length: VEHICLES }, (_, i) => makeVehicle(i, now0));
  let cursor = 0;
  let owed = 0; // fractional pings carried between ticks
  let sent = 0;
  let last = Date.now();
  let lastReport = last;
  console.log(`[sim] ${VEHICLES} vehicles, ${SHARDS} shards, target ${rate}/s`);

  for (;;) {
    const t = Date.now();
    const eff = t < burstUntil ? rate * 5 : rate;
    owed += (eff * Math.min(1, (t - last) / 1000)); // cap the catch-up at 1s so a stall cannot create a giant burst
    last = t;
    const n = Math.floor(owed);
    owed -= n;
    for (let k = 0; k < n; k++) {
      const i = cursor++ % VEHICLES;
      const v = fleet[i];
      if (!v) continue;
      const p = stepVehicle(i, v, t);
      confirm.publish(EX_PINGS, `s${shardOf(i)}`, Buffer.from(JSON.stringify(p)), { persistent: true, contentType: 'application/json' });
    }
    // Publisher confirms: backpressure comes from waiting for the broker, not from guessing.
    await confirm.waitForConfirms();
    sent += n;
    if (t - lastReport >= 1000) {
      publishOut(ch, { k: 'pub', perSec: Math.round((sent * 1000) / (t - lastReport)) });
      sent = 0;
      lastReport = t;
    }
    await sleep(Math.max(0, TICK_MS - (Date.now() - t)));
  }
}
