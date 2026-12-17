import { describe, test, expect, afterAll } from 'bun:test';
import { RedisQueueDriver } from './drivers/redis.driver';
import type { Job } from './queue';

// Unit tests for the RedisQueueDriver wrapper using a fake Bun.redis so they
// run without a Redis server. The dedicated live suite is in redis.driver.test.ts.
const g = globalThis as any;
const originalRedis = g.Bun.redis;

const calls: any[] = [];
const fakeRedis = {
  async zadd(key: string, score: number, member: string) { calls.push(['zadd', key, score, member]); return 1; },
  async zcount(key: string, min: string, max: string) { calls.push(['zcount', key, min, max]); return 3; },
  async del(key: string) { calls.push(['del', key]); return 1; },
  async send(cmd: string, args: any[]) { calls.push(['send', cmd, args]); return JSON.stringify({ id: 'claimed' }); },
  async close() { calls.push(['close']); },
};
g.Bun.redis = fakeRedis;

afterAll(() => {
  g.Bun.redis = originalRedis;
});

function makeJob(overrides: Partial<Job> = {}): Job {
  return {
    id: 'j1', queue: 'emails', name: 'send', data: { to: 'a' },
    attempts: 0, maxAttempts: 3, createdAt: Date.now(), runAt: Date.now(),
    ...overrides,
  };
}

describe('RedisQueueDriver — wrapper behavior (fake Bun.redis)', () => {
  test('add, requeue, count, countAll, clear delegate to the correct keys', async () => {
    calls.length = 0;
    const driver = new RedisQueueDriver({ prefix: 'testq' });
    const job = makeJob();
    await driver.add(job);
    expect(calls[0][0]).toBe('zadd');
    expect(calls[0][1]).toBe('testq:emails');
    expect(calls[0][2]).toBe(job.runAt);
    expect(JSON.parse(calls[0][3]).id).toBe('j1');

    await driver.requeue(job, 100);
    expect(calls[1][0]).toBe('zadd');
    expect(calls[1][2]).toBeGreaterThanOrEqual(job.runAt + 90);

    expect(await driver.count('emails')).toBe(3);
    expect(calls[2]).toEqual(['zcount', 'testq:emails', '-inf', expect.any(String)]);
    expect(await driver.count()).toBe(3);
    expect(calls[3][1]).toBe('testq:default');
    expect(await driver.countAll('emails')).toBe(3);
    expect(calls[4]).toEqual(['zcount', 'testq:emails', '-inf', '+inf']);

    await driver.clear('emails');
    expect(calls[5]).toEqual(['del', 'testq:emails']);
    // complete is a no-op because claim removes the member atomically
    await driver.complete(job);
  });

  test('claim runs EVAL and parses the returned job JSON; missing member returns null', async () => {
    calls.length = 0;
    const driver = new RedisQueueDriver({ prefix: 'testq' });
    const claimed = await driver.claim('emails');
    expect(claimed?.id).toBe('claimed');
    expect(calls[0][0]).toBe('send');
    expect(calls[0][1]).toBe('EVAL');
    expect(calls[0][2][2]).toBe('testq:emails');
    expect(Number.isFinite(Number(calls[0][2][3]))).toBe(true);

    g.Bun.redis.send = async () => false;
    expect(await driver.claim('emails')).toBeNull();
    g.Bun.redis.send = async () => null;
    expect(await driver.claim('emails')).toBeNull();
    g.Bun.redis.send = fakeRedis.send;
  });

  test('explicit url constructs a private Bun RedisClient and close releases it', async () => {
    const driver = new RedisQueueDriver({ url: 'redis://127.0.0.1:6379', prefix: 'urlq' });
    expect((driver as any).ownsClient).toBe(true);
    expect((driver as any).redis).toBeDefined();
    await driver.close();
  });

  test('close on shared Bun.redis client does not own or close it', async () => {
    calls.length = 0;
    const driver = new RedisQueueDriver();
    expect((driver as any).ownsClient).toBe(false);
    await driver.close();
    expect(calls.some((c) => c[0] === 'close')).toBe(false);
  });
});
