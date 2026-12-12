import { Injectable, Inject } from '@angular/core';
import { Observable, from, BehaviorSubject, defer } from 'rxjs';
import { finalize, switchMap } from 'rxjs/operators';
import cube, {
  CubeApi,
  CubeApiOptions,
  DryRunResponse,
  LoadMethodOptions,
  Meta,
  Query,
  ResultSet,
  SqlQuery,
} from '@cubejs-client/core';

export type CubeConfig = {
  token: string;
  options?: CubeApiOptions;
};

@Injectable()
export class CubeClient {
  public ready$: BehaviorSubject<boolean> = new BehaviorSubject(false);

  private cubeApi: CubeApi | undefined;

  private latestConfig: CubeConfig | undefined;

  public constructor(@Inject('config') private config: any | Observable<any>) {
    if (this.config instanceof Observable) {
      // A single subscription keeps the last emitted config, so a cold source
      // such as a bare Subject is not re-subscribed (and its already emitted
      // value lost) on the first request.
      this.config.subscribe((nextConfig) => {
        this.latestConfig = nextConfig;
        this.cubeApi = undefined;
        this.ready$.next(true);
      });
    } else {
      this.latestConfig = this.config;
      this.ready$.next(true);
    }
  }

  private apiInstance(): CubeApi {
    if (!this.cubeApi) {
      if (!this.latestConfig) {
        throw new Error(
          'Cannot create CubeApi instance. The config observable has not emitted yet, use ready$ to wait for it.'
        );
      }

      this.cubeApi = cube(this.latestConfig.token, this.latestConfig.options);

      if (!this.cubeApi) {
        throw new Error(
          'Cannot create CubeApi instance. Please check that the config is passed correctly and contains all required options.'
        );
      }
    }

    return this.cubeApi;
  }

  public load(
    query: Query | Query[],
    options?: LoadMethodOptions
  ): Observable<ResultSet<any>> {
    return from(this.apiInstance().load(query, options) as Promise<ResultSet<any>>);
  }

  public sql(
    query: Query | Query[],
    options?: LoadMethodOptions
  ): Observable<SqlQuery> {
    return from(this.apiInstance().sql(query, options));
  }

  public dryRun(
    query: Query | Query[],
    options?: LoadMethodOptions
  ): Observable<DryRunResponse> {
    return from(this.apiInstance().dryRun(query, options));
  }

  public meta(options?: LoadMethodOptions): Observable<Meta> {
    return from(this.apiInstance().meta(options));
  }

  /**
   * Loads each query that `query` emits. A new query drops the result of the
   * previous load, so the stream only emits the latest query's result. A
   * failed load ends the stream with its error. The stream completes once
   * `query` completes and the last load finishes.
   */
  public watch(query, params = {}): Observable<ResultSet<any>> {
    return defer(() => {
      // A load that waits for its result stops polling once a newer load, or
      // the end of the subscription, replaces its value under the key.
      const mutexObj: Record<string, number> = {};

      return from(query).pipe(
        switchMap((currentQuery) => this.load(currentQuery, { mutexObj, mutexKey: 'watch', ...params })),
        finalize(() => {
          mutexObj.watch = 0;
        })
      );
    });
  }
}
