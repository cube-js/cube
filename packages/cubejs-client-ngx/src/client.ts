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
   * Loads each query that `query` emits and emits only the latest query's
   * result. A failed load ends the stream, which completes after `query` does.
   */
  public watch(query, params: any = {}): Observable<ResultSet<any>> {
    return defer(() => {
      // An earlier load stops polling for its result once a newer load, or the
      // end of the subscription, replaces its value under the key.
      const mutexObj: Record<string, number> = {};
      const options = { ...params, mutexObj: params.mutexObj || mutexObj, mutexKey: params.mutexKey || 'watch' };

      // Takes any object with a `subscribe` method, not only an Observable.
      return new Observable<any>((subscriber) => query.subscribe(subscriber)).pipe(
        switchMap((currentQuery) => this.load(currentQuery, options)),
        finalize(() => {
          mutexObj[options.mutexKey] = 0;
        })
      );
    });
  }
}
