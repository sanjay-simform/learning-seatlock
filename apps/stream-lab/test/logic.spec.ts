import { describe, expect, it } from 'vitest';
import { ALERT_COOLDOWN_MS, AnomalyDetector, GX, GY, SHARDS, STOPPED_MS, isOutMsg, isPing, makeVehicle, parseControl, percentile, shardOf, stepVehicle, zoneOf } from '../src/logic';

const ping = (i: number, v: number, ts: number) => ({ i, x: 1, y: 1, v, ts });

describe('stream-lab logic', () => {
  it('flags speeding once per cooldown, not per ping', () => {
    const d = new AnomalyDetector();
    expect(d.observe(ping(1, 120, 0))).toHaveLength(1);
    expect(d.observe(ping(1, 120, 1000))).toHaveLength(0);
    expect(d.observe(ping(1, 120, ALERT_COOLDOWN_MS + 1))).toHaveLength(1);
  });

  it('flags a vehicle stopped for 30s, and resets when it moves', () => {
    const d = new AnomalyDetector();
    expect(d.observe(ping(2, 0, 0))).toHaveLength(0);
    expect(d.observe(ping(2, 0, STOPPED_MS - 1))).toHaveLength(0);
    expect(d.observe(ping(2, 0, STOPPED_MS))).toHaveLength(1);
    d.observe(ping(2, 30, STOPPED_MS + 1)); // moves: timer resets
    expect(d.observe(ping(2, 0, STOPPED_MS * 3))).toHaveLength(0);
  });

  it('keeps vehicles inside the world and zones in range', () => {
    const v = makeVehicle(0, 0);
    for (let t = 1; t <= 5000; t++) {
      const p = stepVehicle(0, v, t * 1000);
      expect(p.x).toBeGreaterThanOrEqual(0);
      expect(p.x).toBeLessThanOrEqual(GX);
      expect(p.y).toBeLessThanOrEqual(GY);
    }
    expect(zoneOf(GX, GY)).toBe(GX * GY - 1);
  });

  it('same vehicle always maps to the same shard', () => {
    expect(shardOf(5)).toBe(shardOf(5 + SHARDS));
  });

  it('percentile', () => {
    expect(percentile([], 0.99)).toBe(0);
    expect(percentile(Array.from({ length: 100 }, (_, i) => i + 1), 0.99)).toBe(99);
  });

  it('rejects wrong-shaped wire data instead of throwing later', () => {
    for (const bad of [null, {}, [1, 2], 'x', 5, { i: 1.5, x: 1, y: 1, v: 1, ts: 1 }, { i: 5000, x: 1, y: 1, v: 1, ts: 1 }, { i: 1, x: NaN, y: 1, v: 1, ts: 1 }]) {
      expect(isPing(bad)).toBe(false);
    }
    expect(isPing({ i: 3, x: 1, y: 2, v: 30, ts: 1 })).toBe(true);
    expect(parseControl({ rate: 'x', slow: 1, burst: 'yes' })).toEqual({});
    expect(parseControl({ rate: 2000, slow: true })).toEqual({ rate: 2000, slow: true });
    expect(parseControl(null)).toEqual({});
    expect(isOutMsg(null)).toBe(false);
    expect(isOutMsg({ k: 'agg', perSec: 1, p50: 1, p99: 1, zones: [1] })).toBe(false);
    expect(isOutMsg({ k: 'pub', perSec: 5 })).toBe(true);
  });
});
