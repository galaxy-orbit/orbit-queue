import { describe, test, expect } from 'bun:test';
import { QueueModule, QUEUE_SERVICE, QUEUE_OPTIONS, QueueService, MemoryQueueDriver } from './index';
import { RedisQueueDriver } from './drivers/redis.driver';
import type { Job, QueueDriver } from './queue';

function makeJob(overrides: Partial<Job> = {}): Job {
  return {
    id: 'j1', queue: 'default', name: 'task', data: {},
    attempts: 0, maxAttempts: 3, createdAt: Date.now(), runAt: Date.now(),
    ...overrides,
  };
}

describe('QueueModule wiring', () => {
  test('forRoot defaults to memory driver and exports service/tokens', async () => {
    const dyn = QueueModule.forRoot({ pollIntervalMs: 5 });
    expect(dyn.global).toBe(true);
    expect(dyn.exports).toContain(QUEUE_SERVICE);
    expect(dyn.exports).toContain(QueueService);
    expect(dyn.exports).toContain(QUEUE_OPTIONS);
    const driverFactory = (dyn.providers!.find((p: any) => (p as any).provide === 'QUEUE_DRIVER') as any).useFactory;
    expect(driverFactory({})).toBeInstanceOf(MemoryQueueDriver);

    const serviceFactory = (dyn.providers!.find((p: any) => (p as any).provide === QUEUE_SERVICE) as any).useFactory;
    const driver = new MemoryQueueDriver();
    const service = serviceFactory({ pollIntervalMs: 5 }, driver);
    expect(service).toBeInstanceOf(QueueService);
    const seen: any[] = [];
    service.register('job', { process: (j: Job) => { seen.push(j.data); } });
    await service.add('job', { ok: true });
    expect(await service.processOnce()).toBe(true);
    expect(seen).toEqual([{ ok: true }]);
  });

  test('forRoot with redis driver builds a RedisQueueDriver (no connection until used)', () => {
    const dyn = QueueModule.forRoot({ driver: 'redis', redisUrl: undefined, redisPrefix: 'orbit:test:deep' });
    const driverFactory = (dyn.providers!.find((p: any) => (p as any).provide === 'QUEUE_DRIVER') as any).useFactory;
    const driver = driverFactory({ driver: 'redis', redisPrefix: 'orbit:test:deep' });
    expect(driver).toBeInstanceOf(RedisQueueDriver);
    expect((driver as any).prefix).toBe('orbit:test:deep');
  });

  test('forRoot with custom driver instance passes it through', () => {
    const driver = new MemoryQueueDriver();
    const dyn = QueueModule.forRoot({ driver });
    const driverFactory = (dyn.providers!.find((p: any) => (p as any).provide === 'QUEUE_DRIVER') as any).useFactory;
    expect(driverFactory({ driver })).toBe(driver);
  });

  test('forRootAsync resolves options and driver via factory', async () => {
    const dyn = QueueModule.forRootAsync({
      inject: ['CFG'],
      useFactory: async (cfg: any) => ({ pollIntervalMs: cfg.interval, driver: new MemoryQueueDriver() }),
    });
    expect(dyn.global).toBe(true);
    const optionsProvider = dyn.providers!.find((p: any) => (p as any).provide === QUEUE_OPTIONS) as any;
    expect(optionsProvider.inject).toEqual(['CFG']);
    const options = await optionsProvider.useFactory({ interval: 7 });
    expect(options.pollIntervalMs).toBe(7);
    const driverFactory = (dyn.providers!.find((p: any) => (p as any).provide === 'QUEUE_DRIVER') as any).useFactory;
    expect(driverFactory(options)).toBe(options.driver);
    expect(driverFactory({})).toBeInstanceOf(MemoryQueueDriver);
    const serviceFactory = (dyn.providers!.find((p: any) => (p as any).provide === QUEUE_SERVICE) as any).useFactory;
    const service = serviceFactory(options, options.driver);
    expect(service).toBeInstanceOf(QueueService);
  });
});

describe('QueueService — custom job ids, unknown handlers, concurrency, and retries', () => {
  test('add uses driver.newId when available and falls back otherwise', async () => {
    const driver = new MemoryQueueDriver();
    const service = new QueueService({ driver });
    const job = await service.add('noop', { a: 1 });
    expect(job.id).toMatch(/^job_/);
    expect(job.maxAttempts).toBe(3);
    expect(job.attempts).toBe(0);

    const minimalDriver: QueueDriver = {
      async add() {},
      async claim() { return null; },
      async requeue() {},
      async complete() {},
      async count() { return 0; },
    };
    const fallback = new QueueService({ driver: minimalDriver });
    const job2 = await fallback.add('x', {}, { maxAttempts: 7, delayMs: 0, queue: 'q1' });
    expect(job2.id).toMatch(/^job_\d+_/);
    expect(job2.maxAttempts).toBe(7);
    expect(job2.queue).toBe('q1');
  });

  test('unknown job names are parked with a requeue delay and do not run', async () => {
    const driver = new MemoryQueueDriver();
    const requeued: Array<{ id: string; delay: number }> = [];
    const originalRequeue = driver.requeue.bind(driver);
    driver.requeue = async (job, delay) => { requeued.push({ id: job.id, delay }); return originalRequeue(job, delay); };
    const service = new QueueService({ driver, pollIntervalMs: 5 });
    service.register('known', { process: () => {} });
    await service.add('unknown', { x: 1 });
    expect(await service.processOnce()).toBe(false);
    expect(requeued).toEqual([{ id: expect.any(String), delay: 1000 }]);
  });

  test('processOnce routes jobs to their own handler when multiple handlers share a queue', async () => {
    const service = new QueueService({ retryDelayMs: 5 });
    const seen: string[] = [];
    const failed: string[] = [];
    service.register('alpha', { process: (job) => { seen.push('alpha:' + job.id); } });
    service.register('beta', {
      process: () => { throw new Error('beta failed'); },
      maxAttempts: 1,
      onFailed: (job, err) => failed.push(job.name + ':' + err.message),
    });
    await service.add('beta', {});
    expect(await service.processOnce()).toBe(true);
    expect(seen).toEqual([]);
    expect(failed).toEqual(['beta:beta failed']);
    await service.add('alpha', {});
    expect(await service.processOnce()).toBe(true);
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatch(/^alpha:job_2_/);
  });

  test('processOnce retries a failing shared-queue handler and calls onFailed after maxAttempts', async () => {
    const service = new QueueService({ retryDelayMs: 1 });
    let attempts = 0;
    const failures: string[] = [];
    service.register('first', { process: () => {} });
    service.register('flaky', {
      process: () => { attempts++; if (attempts < 2) throw new Error('retry me'); },
      maxAttempts: 2,
      onFailed: (job, error) => failures.push(error.message),
    });
    await service.add('flaky', {});
    expect(await service.processOnce()).toBe(true);
    expect(attempts).toBe(1);
    expect(failures).toEqual([]);
    await new Promise((r) => setTimeout(r, 10));
    expect(await service.processOnce()).toBe(true);
    expect(attempts).toBe(2);
    expect(failures).toEqual([]);

    let attempts2 = 0;
    const failures2: string[] = [];
    service.register('always', {
      process: () => { attempts2++; throw new Error('never works'); },
      maxAttempts: 1,
      onFailed: (_job, error) => failures2.push(error.message),
    });
    await service.add('always', {});
    expect(await service.processOnce()).toBe(true);
    expect(attempts2).toBe(1);
    expect(failures2).toEqual(['never works']);
  });

  test('concurrent workers respect the concurrency limit', async () => {
    const service = new QueueService({ concurrency: 2, pollIntervalMs: 5 });
    let active = 0;
    let maxActive = 0;
    const processed: number[] = [];
    service.register('slow', {
      process: async (job) => {
        active++;
        maxActive = Math.max(maxActive, active);
        await new Promise((r) => setTimeout(r, 20));
        processed.push(job.data.n);
        active--;
      },
    });
    service.start();
    await Promise.all([1, 2, 3, 4].map((n) => service.add('slow', { n })));
    await new Promise((r) => setTimeout(r, 150));
    service.stop();
    expect(processed.sort()).toEqual([1, 2, 3, 4]);
    expect(maxActive).toBe(2);
  });

  test('jobs without a registered handler are parked by the polling loop', async () => {
    const driver = new MemoryQueueDriver();
    const requeued: number[] = [];
    const original = driver.requeue.bind(driver);
    driver.requeue = async (job, delay) => { requeued.push(delay); return original(job, delay); };
    const service = new QueueService({ driver, pollIntervalMs: 5 });
    service.register('known', { process: () => {} });
    await service.add('orphan', {});
    service.start();
    await new Promise((r) => setTimeout(r, 30));
    service.stop();
    expect(requeued.length).toBeGreaterThanOrEqual(1);
    expect(requeued.every((d) => d === 1000)).toBe(true);
  });

  test('processOnce retries and then fails a job handled by the matched handler', async () => {
    const service = new QueueService({ retryDelayMs: 1 });
    const failures: string[] = [];
    let attempts = 0;
    service.register('only', {
      process: () => { attempts++; throw new Error('still broken'); },
      maxAttempts: 2,
      onFailed: (_job, error) => failures.push(error.message),
    });
    await service.add('only', {});
    expect(await service.processOnce()).toBe(true);
    expect(attempts).toBe(1);
    expect(failures).toEqual([]);
    // retry delay for attempt 1 is retryDelayMs * 2^0 = 1ms
    await new Promise((r) => setTimeout(r, 10));
    expect(await service.processOnce()).toBe(true);
    expect(attempts).toBe(2);
    expect(failures).toEqual(['still broken']);
    expect(await service.processOnce()).toBe(false);
  });

  test('start stops polling once stop() is called and count delegates to driver', async () => {
    const service = new QueueService({ pollIntervalMs: 5 });
    service.start();
    await service.add('x', {});
    expect(await service.count()).toBe(1);
    service.stop();
    expect(await service.count()).toBe(1);
  });
});

describe('MemoryQueueDriver — ordering and delayed jobs', () => {
  test('claim skips future jobs and filters by queue', async () => {
    const driver = new MemoryQueueDriver();
    await driver.add(makeJob({ id: 'future', runAt: Date.now() + 1000 }));
    await driver.add(makeJob({ id: 'other', queue: 'other', runAt: 0 }));
    await driver.add(makeJob({ id: 'due', runAt: 0 }));
    expect((await driver.claim('default'))?.id).toBe('due');
    expect(await driver.claim('default')).toBeNull();
    expect((await driver.claim('other'))?.id).toBe('other');
    expect(await driver.count()).toBe(1);
  });
});
