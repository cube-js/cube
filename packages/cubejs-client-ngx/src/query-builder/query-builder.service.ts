import { Injectable, OnDestroy } from '@angular/core';
import {
  Meta,
  ResultSet,
  Query as TCubeQuery,
  PivotQuery,
  PivotConfig as TPivotConfig,
  TimeDimensionGranularity,
  isQueryPresent,
  defaultHeuristics,
  defaultOrder,
} from '@cubejs-client/core';
import { BehaviorSubject, defer, EMPTY, of, Subject, Subscription } from 'rxjs';
import { catchError, switchMap, take } from 'rxjs/operators';

import { CubeClient } from '../client';
import { Query } from './query';
import { BuilderMeta } from './builder-meta';
import { PivotConfig } from './pivot-config';
import { ChartType, TChartType } from './chart-type';
import { StateSubject } from './common';

export type TQueryBuilderState = {
  query?: TCubeQuery;
  pivotConfig?: TPivotConfig;
  chartType?: TChartType;
};

@Injectable()
export class QueryBuilderService implements OnDestroy {
  private _cube: CubeClient;

  private _meta: Meta;

  private _query: Query;

  private _disableHeuristics: boolean = false;

  private _resolveQuery: (query: Query) => void;

  private _resolveBuilderMeta: (query: BuilderMeta) => void;

  // The last granularity in use, which removing the last dimension restores
  protected _sessionGranularity: TimeDimensionGranularity | null = null;

  // Emits the query to dry run, or null to drop the dry run in flight
  protected _dryRunQuery$ = new Subject<TCubeQuery | null>();

  protected _metaSubscription: Subscription | undefined;

  protected _stateSubscription: Subscription | undefined;

  public readonly builderMeta = new Promise<BuilderMeta>((resolve) => {
    this._resolveBuilderMeta = resolve;
  });

  public readonly query = new Promise<Query>((resolve) => {
    this._resolveQuery = resolve;
  });

  public readonly state = new BehaviorSubject<TQueryBuilderState>({});

  // The error of the last dry run. The next change to the query clears it.
  public readonly queryError = new BehaviorSubject<Error | null>(null);

  // The error of the last metadata request. `query` and `builderMeta` stay pending
  // until the next config or `setCubeClient` call, which clears it, loads the metadata.
  public readonly metaError = new BehaviorSubject<Error | null>(null);

  public pivotConfig: PivotConfig;

  public chartType: ChartType;

  public constructor() {
    this._dryRunQuery$
      .pipe(
        switchMap((query) => (query
          // `dryRun` throws when the client has no config: `defer` keeps the stream alive
          ? defer(() => this._cube.dryRun(query)).pipe(catchError((error) => {
            console.error(error);
            this.queryError.next(error);
            return of(null);
          }))
          : EMPTY))
      )
      .subscribe((dryRunResponse) => {
        if (dryRunResponse) {
          this.pivotConfig.set(
            ResultSet.getNormalizedPivotConfig(
              dryRunResponse.pivotQuery,
              this.pivotConfig.get()
            )
          );
        }
      });
  }

  private async init() {
    this.pivotConfig = new PivotConfig(null);
    this.chartType = new ChartType('line');

    this.loadMeta((meta) => {
      this._meta = meta;

      this._query = new Query(
        this._meta,
        this._handleQueryChange.bind(this)
      );
      this._resolveQuery(this._query);
      this._resolveBuilderMeta(new BuilderMeta(this._meta));
    });

    this.subscribe();
  }

  // Waits for a config, and starts again with each new one until the metadata loads
  protected loadMeta(onLoad: (meta: Meta) => void) {
    this._metaSubscription?.unsubscribe();
    // A stub of the client in an app's tests can have no `ready$`
    this._metaSubscription = (this._cube.ready$ || of(true))
      .pipe(
        switchMap((ready) => {
          if (this.metaError.getValue()) {
            this.metaError.next(null);
          }

          return ready
            ? defer(() => this._cube.meta()).pipe(catchError((error) => {
              console.error(error);
              this.metaError.next(error);
              return EMPTY;
            }))
            : EMPTY;
        }),
        take(1)
      )
      .subscribe(onLoad);
  }

  public ngOnDestroy() {
    this._metaSubscription?.unsubscribe();
  }

  private _handleQueryChange(
    newQuery: TCubeQuery,
    oldQuery: TCubeQuery,
    _query: Query,
    partialQuery?: Partial<TCubeQuery>
  ): TCubeQuery {
    if (!partialQuery) {
      this._sessionGranularity = null;
    }

    if (this._disableHeuristics) {
      return newQuery;
    }

    // A whole query comes from the app or from a saved state: take it as it is
    const query = partialQuery ? this._applyHeuristics(newQuery, oldQuery || {}) : newQuery;
    this._startDryRun(isQueryPresent(query) ? query : null);

    return query;
  }

  protected _applyHeuristics(newQuery: TCubeQuery, oldQuery: TCubeQuery): TCubeQuery {
    this._sessionGranularity = oldQuery.timeDimensions?.[0]?.granularity || this._sessionGranularity;

    const { query, chartType, shouldApplyHeuristicOrder, sessionGranularity } = defaultHeuristics(
      { query: newQuery },
      oldQuery,
      {
        meta: this._meta,
        sessionGranularity: this._sessionGranularity || undefined,
      }
    );

    if (sessionGranularity === null) {
      this._sessionGranularity = null;
    }

    if (chartType && chartType !== this.chartType.get()) {
      this.chartType.set(chartType);
    }

    if (!shouldApplyHeuristicOrder) {
      return query;
    }

    // The old layout doesn't fit the new query, such as a dimension on a time axis
    this.pivotConfig.set(ResultSet.getNormalizedPivotConfig(query as PivotQuery));

    return { ...query, order: defaultOrder(query) };
  }

  protected _startDryRun(query: TCubeQuery | null) {
    if (this.queryError.getValue()) {
      this.queryError.next(null);
    }
    this._dryRunQuery$.next(query);
  }

  public setCubeClient(cubeClient: CubeClient) {
    this._cube = cubeClient;
    this.init();
  }

  // Runs again on each `setCubeClient` and `deserialize`, so it replaces the last subscription
  private subscribe() {
    this._stateSubscription?.unsubscribe();
    const subscription = new Subscription();
    this._stateSubscription = subscription;

    Object.getOwnPropertyNames(this).forEach((key) => {
      // `_query` is in `state` as `query`
      if (this[key] instanceof StateSubject && !(this[key] instanceof Query)) {
        subscription.add(this[key].subject.subscribe((value) => this.setPartialState({
          [key]: value,
        })));
      }
    });
    this.query.then((query) => {
      // A later call can replace this subscription before the metadata loads
      if (!subscription.closed) {
        subscription.add(query.subject.subscribe((cubeQuery) => {
          this.setPartialState({
            query: cubeQuery,
          });
        }));
      }
    });
  }

  public async deserialize(state) {
    if (state.query) {
      (await this.query).setQuery(state.query);
    }

    Object.entries(state).forEach(([key, value]) => {
      if (this[key] instanceof StateSubject) {
        this[key].set(value);
      }
    });

    this.subscribe();
  }

  public setPartialState(partialState) {
    this.state.next({
      ...this.state.getValue(),
      ...partialState,
    });
  }

  public disableHeuristics() {
    this._disableHeuristics = true;
    this._startDryRun(null);
  }

  public enableHeuristics() {
    this._disableHeuristics = false;
  }
}
