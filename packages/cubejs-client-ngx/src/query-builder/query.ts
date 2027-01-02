import { isQueryPresent, Meta, Query as TCubeQuery } from '@cubejs-client/core';

import { StateSubject, withoutNoneOrder, withoutRemovedOrder } from './common';
import { BaseMember, FilterMember, Order, TimeDimensionMember } from './query-members';

export enum MemberType {
  Measures = 'measures',
  Dimensions = 'dimensions',
  Segments = 'segments',
  TimeDimensions = 'timeDimensions',
  Filters = 'filters',
  // an enum member is not a binding, so this does not shadow the imported `Order`
  // eslint-disable-next-line no-shadow
  Order = 'order',
}

export type OnChangeCallback = (
  newQuery: TCubeQuery,
  oldQuery: TCubeQuery,
  query: Query,
  // The fields that change, or undefined when `setQuery` replaces the query
  partialQuery?: Partial<TCubeQuery>
) => TCubeQuery;

export class Query extends StateSubject<TCubeQuery> {
  public measures: BaseMember;

  public dimensions: BaseMember;

  public segments: BaseMember;

  public timeDimensions: TimeDimensionMember;

  public filters: FilterMember;

  public order: Order;

  public constructor(
    public meta: Meta,
    private _onBeforeChange: OnChangeCallback = (newQuery) => newQuery
  ) {
    super({});
    this.init();
  }

  private init() {
    this.measures = new BaseMember(this, MemberType.Measures);
    this.dimensions = new BaseMember(this, MemberType.Dimensions);
    this.segments = new BaseMember(this, MemberType.Segments);
    this.timeDimensions = new TimeDimensionMember(this);
    this.filters = new FilterMember(this);
    this.order = new Order(this);
  }

  public asCubeQuery(): TCubeQuery {
    return this.subject.getValue() || {};
  }

  public setQuery(query: TCubeQuery) {
    this.subject.next(this._onBeforeChange(withoutNoneOrder(query), this.subject.getValue(), this));
  }

  public setPartialQuery(partialQuery: Partial<TCubeQuery>) {
    const oldQuery = this.subject.getValue();
    const newQuery = withoutRemovedOrder(
      withoutNoneOrder({ ...oldQuery, ...partialQuery }),
      oldQuery
    );

    this.subject.next(this._onBeforeChange(newQuery, oldQuery, this, partialQuery));
  }

  public setLimit(limit: number) {
    this.setPartialQuery({ limit });
  }

  public isPresent(): boolean {
    return isQueryPresent(this.asCubeQuery());
  }
}
