import { LRUCache } from 'lru-cache';
import moment from 'moment-timezone';
import { QueryCache } from '../adapter/QueryCache';
import type { ContextRead } from '../adapter/ContextReads';

export class CompilerCache extends QueryCache {
  protected readonly queryCache: LRUCache<string, QueryCache>;

  protected readonly rbacCache: LRUCache<string, any>;

  // Rendered watermark queries of refresh groups, shared by every query that renders them alike
  protected readonly refreshGroupQueriesCache: LRUCache<string, unknown[][]>;

  // Versions of refresh groups, kept as the watermark queries are
  protected readonly refreshGroupVersionsCache: LRUCache<string, string>;

  // The sets of context values each refresh group's rendering read, which key the two caches above
  protected readonly refreshGroupContextReadsCache: LRUCache<string, ContextRead[][]>;

  // Cubes patched with the visibility of one set of applicable access policies. An entry copies
  // the member arrays and the members it hides; the count bound caps it at 64 such copies
  protected readonly visibilityCache: LRUCache<string, any>;

  // Time zones whose UTC offset is baked into generated SQL (interval refresh keys), with the offset
  // they had when first seen. A zone whose offset has moved since joins every query cache key
  protected readonly utcOffsetTimeZones: Map<string, number> = new Map();

  // Zones already classified (tracked or not), so trackUtcOffset runs once per zone
  protected readonly classifiedTimeZones: Set<string> = new Set();

  // changedUtcOffsets() result, valid from when it was computed until the earliest next offset
  // transition of a tracked zone (a clock set back recomputes it too)
  protected changedUtcOffsetsMemo: {
    offsets: Record<string, number> | undefined;
    validFrom: number;
    validUntil: number;
  } | undefined;

  public constructor(
    { maxQueryCacheSize, maxQueryCacheAge }: { maxQueryCacheSize?: number; maxQueryCacheAge?: number }
  ) {
    super();

    this.queryCache = new LRUCache({
      max: maxQueryCacheSize || 10000,
      ttl: ((maxQueryCacheAge ?? 0) * 1000) || 1000 * 60 * 10,
      updateAgeOnGet: true
    });

    this.refreshGroupQueriesCache = new LRUCache({
      max: 10000,
      ttl: ((maxQueryCacheAge ?? 0) * 1000) || 1000 * 60 * 10,
      updateAgeOnGet: true
    });

    this.refreshGroupVersionsCache = new LRUCache({
      max: 10000,
      ttl: ((maxQueryCacheAge ?? 0) * 1000) || 1000 * 60 * 10,
      updateAgeOnGet: true
    });

    this.refreshGroupContextReadsCache = new LRUCache({
      max: 10000,
      ttl: ((maxQueryCacheAge ?? 0) * 1000) || 1000 * 60 * 10,
      updateAgeOnGet: true
    });

    this.rbacCache = new LRUCache({
      max: 10000,
      ttl: 1000 * 60 * 5, // 5 minutes
    });

    this.visibilityCache = new LRUCache({
      max: 64,
      ttl: 1000 * 60 * 5, // 5 minutes, renewed while the set of policies is in use
      updateAgeOnGet: true,
    });
  }

  public getRbacCacheInstance(): LRUCache<string, any> {
    return this.rbacCache;
  }

  public getRefreshGroupQueriesCacheInstance(): LRUCache<string, unknown[][]> {
    return this.refreshGroupQueriesCache;
  }

  public getRefreshGroupVersionsCacheInstance(): LRUCache<string, string> {
    return this.refreshGroupVersionsCache;
  }

  public getRefreshGroupContextReadsCacheInstance(): LRUCache<string, ContextRead[][]> {
    return this.refreshGroupContextReadsCache;
  }

  public getVisibilityCacheInstance(): LRUCache<string, any> {
    return this.visibilityCache;
  }

  public trackUtcOffset(timezone: string): void {
    if (this.classifiedTimeZones.has(timezone)) {
      return;
    }
    this.classifiedTimeZones.add(timezone);
    // A zone with one offset (UTC, an unknown zone resolving to UTC) never changes the key
    const zone = moment.tz.zone(timezone);
    if (zone && new Set(zone.offsets).size > 1) {
      this.utcOffsetTimeZones.set(timezone, moment.tz(timezone).utcOffset());
      this.changedUtcOffsetsMemo = undefined;
    }
  }

  // Only the zones whose offset differs from the one they were first seen with, so keys stay as
  // they were until a DST change, and a recompile (a new CompilerCache) resets them
  protected changedUtcOffsets(): Record<string, number> | undefined {
    const now = Date.now();
    const memo = this.changedUtcOffsetsMemo;
    if (memo && now >= memo.validFrom && now < memo.validUntil) {
      return memo.offsets;
    }

    let offsets: Record<string, number> | undefined;
    let validUntil = Infinity;

    for (const [timezone, trackedOffset] of this.utcOffsetTimeZones) {
      const offset = moment.tz(timezone).utcOffset();
      if (offset !== trackedOffset) {
        offsets = offsets || {};
        offsets[timezone] = offset;
      }
      // `untils` holds the end of each offset period in ms, ascending; the first one past now
      // is this zone's next transition
      const nextTransition = moment.tz.zone(timezone)?.untils.find(until => until > now);
      if (nextTransition !== undefined && nextTransition < validUntil) {
        validUntil = nextTransition;
      }
    }

    this.changedUtcOffsetsMemo = { offsets, validFrom: now, validUntil };

    return offsets;
  }

  public getQueryCache(key: unknown): QueryCache {
    // A query cache entry holds SQL with UTC offsets baked in. A process that keeps asking for the
    // same query never lets the entry expire, so a DST change has to start a new one
    const utcOffsets = this.changedUtcOffsets();
    const keyString = utcOffsets ? JSON.stringify({ key, utcOffsets }) : JSON.stringify(key);

    const exist = this.queryCache.get(keyString);
    if (exist) {
      return exist;
    }

    const result = new QueryCache();
    this.queryCache.set(keyString, result);

    return result;
  }
}
