import { EventEmitter } from 'node:events';
import type { SchemaOverview } from '@directus/types';
import { beforeEach, describe, expect, test, vi } from 'vitest';

const bus = vi.hoisted(() => {
	const handlers = new Map<string, (opts: any) => Promise<void> | void>();

	return {
		handlers,
		publish: vi.fn(),
		subscribe: vi.fn((event: string, handler: (opts: any) => Promise<void> | void) => {
			handlers.set(event, handler);
		}),
	};
});

vi.mock('@directus/env', async () => {
	const { mockUseEnv } = await import('./test-utils/env.js');

	return mockUseEnv({
		CACHE_ENABLED: true,
		CACHE_STORE: 'memory',
		CACHE_AUTO_PURGE: true,
		CACHE_NAMESPACE: 'directus-test',
		CACHE_TTL: 600_000,
		CACHE_SYSTEM_TTL: 600_000,
	});
});

vi.mock('./bus/index.js', () => ({
	useBus: () => ({ publish: bus.publish, subscribe: bus.subscribe }),
}));

vi.mock('./redis/index.js', () => ({ redisConfigAvailable: () => true }));

vi.mock('./permissions/cache.js', () => ({ clearCache: vi.fn() }));

vi.mock('./logger/index.js', () => ({
	useLogger: () => ({ warn: vi.fn(), info: vi.fn(), error: vi.fn() }),
}));

const { clearSystemCache, getCache, registerCacheReconnectPurge, setMemorySchemaCache, getMemorySchemaCache } =
	await import('./cache.js');

const SCHEMA = { collections: {}, relations: [] } as unknown as SchemaOverview;

describe('permission writes do not purge the schema cache', () => {
	beforeEach(async () => {
		vi.clearAllMocks();
		await getCache().lockCache.delete('system-cache-lock');
	});

	test('clearSystemCache keeps the schema cached when autoPurgeSchema is false', async () => {
		setMemorySchemaCache(SCHEMA);

		await clearSystemCache({ autoPurgeSchema: false });

		expect(getMemorySchemaCache()).toBeDefined();
	});

	test('clearSystemCache purges the schema cache on a full (default) clear', async () => {
		setMemorySchemaCache(SCHEMA);

		await clearSystemCache();

		expect(getMemorySchemaCache()).toBeUndefined();
	});

	test('the autoPurgeSchema flag is propagated to peers', async () => {
		await clearSystemCache({ autoPurgeSchema: false });

		expect(bus.publish).toHaveBeenCalledWith('schemaChanged', expect.objectContaining({ autoPurgeSchema: false }));
	});

	test('a peer keeps the schema cached when autoPurgeSchema is false', async () => {
		setMemorySchemaCache(SCHEMA);

		await bus.handlers.get('schemaChanged')!({ autoPurgeSchema: false });

		expect(getMemorySchemaCache()).toBeDefined();
	});

	test('a peer purges the schema cache on a structural change', async () => {
		setMemorySchemaCache(SCHEMA);

		await bus.handlers.get('schemaChanged')!({});

		expect(getMemorySchemaCache()).toBeUndefined();
	});
});

describe('purge the data cache when Redis (re)connects', () => {
	function createClient(status?: string) {
		const client = new EventEmitter() as EventEmitter & { status?: string };

		if (status) client.status = status;

		return client;
	}

	test('purges once when the cache client first connects', async () => {
		const client = createClient();
		const purge = vi.fn(async () => {});

		registerCacheReconnectPurge(client, purge);

		client.emit('ready');
		await new Promise((resolve) => setTimeout(resolve, 0));

		expect(purge).toHaveBeenCalledTimes(1);
	});

	test('purges when the client is already connected at registration', async () => {
		const client = createClient('ready');
		const purge = vi.fn(async () => {});

		registerCacheReconnectPurge(client, purge);
		await new Promise((resolve) => setTimeout(resolve, 0));

		expect(purge).toHaveBeenCalledTimes(1);
	});

	test('does not purge again on a later ready without a disconnect in between', async () => {
		const client = createClient();
		const purge = vi.fn(async () => {});

		registerCacheReconnectPurge(client, purge);

		client.emit('ready');
		await new Promise((resolve) => setTimeout(resolve, 0));
		client.emit('ready');
		await new Promise((resolve) => setTimeout(resolve, 0));

		expect(purge).toHaveBeenCalledTimes(1);
	});

	test('purges again after the connection drops and comes back', async () => {
		vi.useFakeTimers();

		try {
			const client = createClient();
			const purge = vi.fn(async () => {});

			registerCacheReconnectPurge(client, purge);

			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);
			vi.advanceTimersByTime(6000);

			client.emit('close');
			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			expect(purge).toHaveBeenCalledTimes(2);
		} finally {
			vi.useRealTimers();
		}
	});

	test('treats an error as a dropped connection and purges on the next ready', async () => {
		vi.useFakeTimers();

		try {
			const client = createClient();
			const purge = vi.fn(async () => {});

			registerCacheReconnectPurge(client, purge);

			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);
			vi.advanceTimersByTime(6000);

			client.emit('error', new Error('connection lost'));
			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			expect(purge).toHaveBeenCalledTimes(2);
		} finally {
			vi.useRealTimers();
		}
	});

	test('does not start a second purge while one is still running', async () => {
		let release!: () => void;

		const pending = new Promise<void>((resolve) => {
			release = resolve;
		});

		const client = createClient();
		const purge = vi.fn(() => pending);

		registerCacheReconnectPurge(client, purge);

		client.emit('ready');
		client.emit('close');
		client.emit('ready');

		expect(purge).toHaveBeenCalledTimes(1);

		release();
		await pending;
	});

	test('coalesces reconnects that arrive within a few seconds of a purge', async () => {
		vi.useFakeTimers();

		try {
			const client = createClient();
			const purge = vi.fn(async () => {});

			registerCacheReconnectPurge(client, purge);

			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			client.emit('close');
			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			expect(purge).toHaveBeenCalledTimes(1);

			vi.advanceTimersByTime(6000);
			client.emit('close');
			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			expect(purge).toHaveBeenCalledTimes(2);
		} finally {
			vi.useRealTimers();
		}
	});

	test('retries the purge on the next reconnect when a purge fails', async () => {
		vi.useFakeTimers();

		try {
			const client = createClient();
			const purge = vi.fn(async () => {});

			purge.mockRejectedValueOnce(new Error('purge failed'));

			registerCacheReconnectPurge(client, purge);

			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);
			vi.advanceTimersByTime(6000);

			client.emit('close');
			client.emit('ready');
			await vi.advanceTimersByTimeAsync(0);

			expect(purge).toHaveBeenCalledTimes(2);
		} finally {
			vi.useRealTimers();
		}
	});
});
