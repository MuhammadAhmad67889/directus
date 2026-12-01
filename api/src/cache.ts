import { createRequire } from 'node:module';
import { useEnv } from '@directus/env';
import type { SchemaOverview } from '@directus/types';
import Keyv, { type KeyvOptions } from 'keyv';
import { useBus } from './bus/index.js';
import { useLogger } from './logger/index.js';
import { clearCache as clearPermissionCache } from './permissions/cache.js';
import { redisConfigAvailable } from './redis/index.js';
import { compress, decompress } from './utils/compress.js';
import { freezeSchema, unfreezeSchema } from './utils/freeze-schema.js';
import { getConfigFromEnv } from './utils/get-config-from-env.js';

const logger = useLogger();
const env = useEnv();

const require = createRequire(import.meta.url);

let cache: Keyv | null = null;
let systemCache: Keyv | null = null;
let deploymentCache: Keyv | null = null;
let lockCache: Keyv | null = null;

let localSchemaCache: Keyv | null = null;
let memorySchemaCache: Readonly<SchemaOverview> | null = null;

type Store = 'memory' | 'redis';

const messenger = useBus();

interface CacheMessage {
	autoPurgeCache: boolean | undefined;
	autoPurgeSchema?: boolean | undefined;
}

if (redisConfigAvailable()) {
	messenger.subscribe<CacheMessage>('schemaChanged', async (opts) => {
		if (env.CACHE_STORE === 'memory' && env.CACHE_AUTO_PURGE && cache && opts?.['autoPurgeCache'] !== false) {
			await cache.clear();
		}

		if (opts?.autoPurgeSchema !== false) {
			await localSchemaCache?.clear();
			memorySchemaCache = null;
		}
	});
}

export function getCache(): {
	cache: Keyv | null;
	systemCache: Keyv;
	deploymentCache: Keyv;
	localSchemaCache: Keyv;
	lockCache: Keyv;
} {
	const store = env.CACHE_STORE as Store;

	if (env.CACHE_ENABLED && cache === null) {
		const dataCache = getKeyvInstance(store, env.CACHE_TTL);
		dataCache.on('error', (err) => logger.warn(err, `[cache] ${err}`));

		// A purge that runs while Redis is down is lost: Keyv reports the failure
		// but the write still succeeds, so the stale entries stay until the TTL
		// ends. Purge again once the cache store is reachable, so a missed purge
		// (or entries restored from a stale snapshot) cannot survive a restart.
		if (store === 'redis' && env.CACHE_AUTO_PURGE) {
			const redisClient = getCacheRedisClient(dataCache);

			if (redisClient) {
				registerCacheReconnectPurge(redisClient, async () => {
					await dataCache.clear();
					logger.info('[cache] Data cache purged after Redis (re)connected');
				});
			}
		}

		cache = dataCache;
	}

	if (systemCache === null) {
		systemCache = getKeyvInstance(store, env.CACHE_SYSTEM_TTL, '_system');
		systemCache.on('error', (err) => logger.warn(err, `[system-cache] ${err}`));
	}

	if (deploymentCache === null) {
		deploymentCache = getKeyvInstance(store, env.CACHE_DEPLOYMENT_TTL, '_deployment');
		deploymentCache.on('error', (err) => logger.warn(err, `[deployment-cache] ${err}`));
	}

	if (localSchemaCache === null) {
		localSchemaCache = getKeyvInstance('memory', env.CACHE_SYSTEM_TTL, '_schema');
		localSchemaCache.on('error', (err) => logger.warn(err, `[schema-cache] ${err}`));
	}

	if (lockCache === null) {
		lockCache = getKeyvInstance(store, undefined, '_lock');
		lockCache.on('error', (err) => logger.warn(err, `[lock-cache] ${err}`));
	}

	return { cache, systemCache, deploymentCache, localSchemaCache, lockCache };
}

/**
 * The subset of the Redis client surface this module listens to. Keyv's Redis
 * store keeps its own client, so the cache cannot reuse the shared one.
 */
export interface CacheRedisClient {
	on(event: 'ready' | 'close' | 'end' | 'error', listener: (...args: any[]) => void): unknown;
	status?: string | undefined;
}

function getCacheRedisClient(cache: Keyv): CacheRedisClient | null {
	const store = cache.store as { redis?: CacheRedisClient | undefined } | undefined;
	return store?.redis ?? null;
}

// Shortest gap between two reconnect purges. A purge clears everything the
// snapshot could have restored, so a second one moments later has nothing
// stale left to remove; waiting avoids a purge storm on a flapping connection.
const RECONNECT_PURGE_MIN_INTERVAL = 5000;

/**
 * Purge the data cache when its Redis connection first comes up and whenever
 * it comes back after a drop.
 *
 * The first connection covers startup: Redis may have restarted from a
 * snapshot taken before the last purge, so entries that should be gone are
 * back. Later connections only purge when a drop was actually seen, so a
 * healthy connection that re-emits `ready` does not keep clearing the cache.
 * A purge already in flight is not started twice, and a failed purge is
 * retried on the next reconnect.
 */
export function registerCacheReconnectPurge(client: CacheRedisClient, purge: () => Promise<void>): void {
	let firstConnection = true;
	let sawDisconnect = false;
	let purgeRunning: Promise<void> | null = null;
	let lastPurgeAt = 0;

	const markDisconnected = () => {
		sawDisconnect = true;
	};

	client.on('close', markDisconnected);
	client.on('end', markDisconnected);
	client.on('error', markDisconnected);

	const onReady = () => {
		if (!firstConnection && !sawDisconnect) return;
		if (purgeRunning) return;
		if (Date.now() - lastPurgeAt < RECONNECT_PURGE_MIN_INTERVAL) return;

		firstConnection = false;
		sawDisconnect = false;
		lastPurgeAt = Date.now();

		purgeRunning = purge()
			.catch(() => {
				// The failure is already reported through the cache error handler.
				// Try again on the next reconnect instead of leaving stale entries.
				sawDisconnect = true;
			})
			.finally(() => {
				purgeRunning = null;
			});
	};

	client.on('ready', onReady);

	// A client that is already connected when this runs never emits another
	// `ready`, so treat it as a fresh connection.
	if (client.status === 'ready') {
		onReady();
	}
}

export async function flushCaches(forced?: boolean): Promise<void> {
	const { cache } = getCache();
	await clearSystemCache({ forced });
	await cache?.clear();
}

export async function clearSystemCache(opts?: {
	forced?: boolean | undefined;
	autoPurgeCache?: false | undefined;
	autoPurgeSchema?: false | undefined;
}): Promise<void> {
	const { systemCache, localSchemaCache, lockCache } = getCache();

	// Flush system cache when forced or when system cache lock not set
	if (opts?.forced || !(await lockCache.get('system-cache-lock'))) {
		await lockCache.set('system-cache-lock', true, 10000);
		await systemCache.clear();
		await lockCache.delete('system-cache-lock');
	}

	// Allow skipping schema purge when necessary (e.g. permission/policy/access writes)
	if (opts?.autoPurgeSchema !== false) {
		await localSchemaCache.clear();
		memorySchemaCache = null;
	}

	// Since a lot of cached permission function rely on the schema it needs to be cleared as well
	await clearPermissionCache();

	messenger.publish<CacheMessage>('schemaChanged', {
		autoPurgeCache: opts?.autoPurgeCache,
		autoPurgeSchema: opts?.autoPurgeSchema,
	});
}

export async function setSystemCache(key: string, value: any, ttl?: number): Promise<void> {
	const { systemCache, lockCache } = getCache();

	if (!(await lockCache.get('system-cache-lock'))) {
		await setCacheValue(systemCache, key, value, ttl);
	}
}

export async function getSystemCache(key: string): Promise<Record<string, any>> {
	const { systemCache } = getCache();

	return await getCacheValue(systemCache, key);
}

export function setMemorySchemaCache(schema: SchemaOverview) {
	if (Object.isFrozen(schema)) {
		memorySchemaCache = schema;
	} else {
		memorySchemaCache = freezeSchema(schema);
	}
}

export function getMemorySchemaCache(): Readonly<SchemaOverview> | undefined {
	if (env.CACHE_SCHEMA_FREEZE_ENABLED) {
		return memorySchemaCache ?? undefined;
	} else if (memorySchemaCache) {
		return unfreezeSchema(memorySchemaCache);
	}

	return undefined;
}

export async function setCacheValue(
	cache: Keyv,
	key: string,
	value: Record<string, any> | Record<string, any>[],
	ttl?: number,
) {
	const compressed = await compress(value);
	await cache.set(key, compressed, ttl);
}

export async function getCacheValue(cache: Keyv, key: string): Promise<any> {
	const value = await cache.get(key);
	if (!value) return undefined;
	const decompressed = await decompress(value);
	return decompressed;
}

/**
 * Store a value in cache with its expiration timestamp for TTL tracking
 */
export async function setCacheValueWithExpiry(
	cache: Keyv,
	key: string,
	value: Record<string, any> | Record<string, any>[],
	ttl: number,
) {
	await setCacheValue(cache, key, value, ttl);
	await setCacheValue(cache, `${key}__expires_at`, { exp: Date.now() + ttl }, ttl);
}

/**
 * Get a cached value along with its remaining TTL
 */
export async function getCacheValueWithTTL(
	cache: Keyv,
	key: string,
): Promise<{ data: any; remainingTTL: number } | undefined> {
	const value = await getCacheValue(cache, key);

	if (!value) return undefined;

	const expiryData = await getCacheValue(cache, `${key}__expires_at`);
	const remainingTTL = expiryData?.exp ? Math.max(0, expiryData.exp - Date.now()) : 0;

	return { data: value, remainingTTL };
}

function getKeyvInstance(store: Store, ttl: number | undefined, namespaceSuffix?: string): Keyv {
	switch (store) {
		case 'redis':
			return new Keyv(getConfig('redis', ttl, namespaceSuffix));
		case 'memory':
		default:
			return new Keyv(getConfig('memory', ttl, namespaceSuffix));
	}
}

function getConfig(store: Store = 'memory', ttl: number | undefined, namespaceSuffix = ''): KeyvOptions {
	const config: KeyvOptions = {
		namespace: `${env.CACHE_NAMESPACE}${namespaceSuffix}`,
		...(ttl && { ttl }),
	};

	if (store === 'redis') {
		const { default: KeyvRedis } = require('@keyv/redis');

		config.store = new KeyvRedis(env['REDIS'] || getConfigFromEnv('REDIS', { omitSuffix: '_NAMESPACE' }), {
			useRedisSets: false,
		});
	}

	return config;
}
