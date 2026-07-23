import { Ratelimit } from "@upstash/ratelimit";
import { Redis } from "@upstash/redis";

type Duration = `${number} ms` | `${number} s` | `${number} m` | `${number} h` | `${number} d`;

// --- In-Memory Fallback Implementation ---
type WindowEntry = {
    timestamps: number[];
};

const store = new Map<string, WindowEntry>();
let requestsSinceCleanup = 0;
const CLEANUP_INTERVAL = 500; // sweep after every N requests

function sweepExpiredKeys(windowMs: number): void {
    const cutoff = Date.now() - windowMs;
    for (const [key, entry] of store.entries()) {
        if (entry.timestamps.every((t) => t <= cutoff)) {
            store.delete(key);
        }
    }
}

function checkRateLimitInMemory(
    key: string,
    limit: number,
    windowMs: number,
): boolean {
    const now = Date.now();
    const cutoff = now - windowMs;

    requestsSinceCleanup++;
    if (requestsSinceCleanup >= CLEANUP_INTERVAL) {
        requestsSinceCleanup = 0;
        sweepExpiredKeys(windowMs);
    }

    let entry = store.get(key);
    if (!entry) {
        entry = { timestamps: [] };
        store.set(key, entry);
    }

    entry.timestamps = entry.timestamps.filter((t) => t > cutoff);

    if (entry.timestamps.length >= limit) {
        return false;
    }

    entry.timestamps.push(now);
    return true;
}

// --- Redis Implementation Setup ---
const redisUrl = process.env.UPSTASH_REDIS_REST_URL;
const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN;

// We use a caching map to store Ratelimit instances because they are parameterized by window
const ratelimiters = new Map<string, Ratelimit>();

let redisClient: Redis | null = null;
if (redisUrl && redisToken) {
    try {
        redisClient = new Redis({
            url: redisUrl,
            token: redisToken,
        });
    } catch (error) {
        console.warn("Failed to initialize Upstash Redis client. Falling back to in-memory rate limiting.", error);
    }
}

/**
 * Check whether `key` has exceeded `limit` requests in the last
 * `windowMs` milliseconds.
 *
 * @returns `true` when the request is allowed, `false` when the limit is hit.
 */
export async function checkRateLimit(
    key: string,
    limit: number,
    windowMs: number,
): Promise<boolean> {
    if (redisClient) {
        try {
            const identifierString = `${windowMs} ms` as Duration;
            
            let limiter = ratelimiters.get(identifierString);
            if (!limiter) {
                limiter = new Ratelimit({
                    redis: redisClient,
                    limiter: Ratelimit.slidingWindow(limit, identifierString),
                    analytics: false,
                });
                ratelimiters.set(identifierString, limiter);
            }
            
            const { success } = await limiter.limit(key);
            return success;
        } catch (error) {
            console.error("Redis rate limiting failed. Falling back to in-memory rate limit.", error);
            // Fallthrough to in-memory on error to avoid breaking production if Redis goes down momentarily
        }
    }

    return checkRateLimitInMemory(key, limit, windowMs);
}
