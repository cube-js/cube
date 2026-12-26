import { LRUCache } from 'lru-cache';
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

  public getQueryCache(key: unknown): QueryCache {
    const keyString = JSON.stringify(key);

    const exist = this.queryCache.get(keyString);
    if (exist) {
      return exist;
    }

    const result = new QueryCache();
    this.queryCache.set(keyString, result);

    return result;
  }
}
