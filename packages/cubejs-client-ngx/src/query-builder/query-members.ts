import {
  TimeDimensionGranularity,
  TQueryOrderObject,
  TQueryOrderArray,
  moveItemInArray,
  Filter,
  UnaryFilter,
  BinaryFilter,
} from '@cubejs-client/core';
import { BehaviorSubject } from 'rxjs';
import equal from 'fast-deep-equal/es6/index.js';

import { Query } from './query';

export type TOrder = 'asc' | 'desc' | 'none';

export type TOrderMember = {
  id: string;
  order: TOrder;
  title: string;
};

type TSort = {
  // The member's name, without the granularity that `name` can have
  id: string;
  name: string;
  direction: TOrder;
  // `orderMembers` shows only the first sort of a member
  isFirst: boolean;
};

export class BaseMember {
  public constructor(
    private query: Query,
    private field: 'measures' | 'dimensions' | 'segments'
  ) {}

  private get members() {
    return this.query.asCubeQuery()[this.field] || [];
  }

  public add(name: string) {
    this.query.setPartialQuery({
      [this.field]: [...this.members, name],
    });
  }

  public replace(name: string, replaceWithName: string) {
    this.query.setPartialQuery({
      [this.field]: this.members.map(
        (currentName) => (currentName === name ? replaceWithName : currentName)
      ),
    });
  }

  public remove(by: string | number) {
    this.query.setPartialQuery({
      [this.field]: this.members.filter((currentName, index) => {
        if (typeof by === 'string') {
          return currentName !== by;
        }

        return index !== by;
      }),
    });
  }

  public set(members: string[]) {
    this.query.setPartialQuery({
      [this.field]: members,
    });
  }

  public asArray() {
    return this.members.map((name) => this.query.meta.resolveMember(name, this.field));
  }
}

export class TimeDimensionMember {
  public constructor(private query: Query) {}

  private get members() {
    return this.query.asCubeQuery().timeDimensions || [];
  }

  public get granularity() {
    return this.members[0]?.granularity;
  }

  public updateTimeDimension(by: string | number, updateWith: any) {
    const timeDimensions = this.members.map((td, index) => {
      if (td.dimension === by || index === by) {
        return {
          ...td,
          ...updateWith,
        };
      }
      return td;
    });

    this.query.setPartialQuery({
      timeDimensions,
    });
  }

  public add(name: string) {
    this.query.setPartialQuery({
      timeDimensions: [
        {
          dimension: name,
        },
      ],
    });
  }

  public remove(name: string) {
    this.query.setPartialQuery({
      timeDimensions: this.members.filter(
        ({ dimension }) => dimension !== name
      ),
    });
  }

  public set(timeDimensions: any[]) {
    this.query.setPartialQuery({
      timeDimensions,
    });
  }

  public setDateRange(by: string | number, dateRange: string | string[]) {
    this.updateTimeDimension(by, { dateRange });
  }

  public setGranularity(by: string | number, granularity: TimeDimensionGranularity) {
    this.updateTimeDimension(by, { granularity });
  }

  public asArray(): any[] {
    return this.members.map((td) => ({
      ...this.query.meta.resolveMember(td.dimension, 'dimensions'),
      ...td,
    }));
  }
}

export class Order {
  public orderMembers = new BehaviorSubject<TOrderMember[]>([]);

  // The members of the query that can have a sort, in the order of the query
  protected _memberIds: string[] = [];

  public constructor(private query: Query) {
    this.query.subject.subscribe(this.handleQueryChange.bind(this));
    this.orderMembers.subscribe(this.handleOrderMembersChange.bind(this));
  }

  private handleOrderMembersChange(orderMembers: TOrderMember[]) {
    const memberSorts = Object.entries(
      Object.fromEntries(
        orderMembers
          .filter(({ order }) => order !== 'none')
          .map(({ id, order }) => [id, order])
      )
    );
    const current = this.sorts();
    const isMember = ({ id }: TSort) => this._memberIds.includes(id);
    const shown = current.filter((sort) => isMember(sort) && sort.isFirst);

    // Compares entries, since their order is the sort priority
    if (equal(memberSorts, shown.map(({ id, direction }) => [id, direction]))) {
      return;
    }

    const names = new Map(shown.map(({ id, name }) => [id, name]));
    const sortedIds = memberSorts.map(([id]) => id);

    // A sort that `orderMembers` doesn't show stays after the one before it, or
    // goes away with the sort of its member. The `undefined` key holds the leading ones.
    const hidden = new Map<string | undefined, TQueryOrderArray>();
    let previousId: string | undefined;
    current.forEach((sort) => {
      const hasSort = sortedIds.includes(sort.id);

      if (shown.includes(sort)) {
        previousId = hasSort ? sort.id : previousId;
      } else if (hasSort || !isMember(sort)) {
        hidden.set(previousId, [...(hidden.get(previousId) || []), [sort.name, sort.direction]]);
      }
    });

    const order = (hidden.get(undefined) || []).concat(
      memberSorts.flatMap<[string, TOrder]>(([id, direction]) => [
        [names.get(id) || id, direction],
        ...(hidden.get(id) || []),
      ])
    );

    this.query.setPartialQuery({
      order: Array.isArray(this.query.asCubeQuery().order) ? order : Object.fromEntries(order),
    });
  }

  private handleQueryChange() {
    const members = [
      ...this.query.measures.asArray(),
      ...this.query.dimensions.asArray(),
      ...this.query.timeDimensions.asArray(),
    ].map<TOrderMember>(({ name, title }) => ({
      id: name,
      order: this.of(name),
      title,
    }));
    const memberIds = members.map(({ id }) => id);

    if (equal(memberIds, this._memberIds)) {
      this.sortByIds(members, this.orderMembers.getValue().map(({ id }) => id));
    }
    this._memberIds = memberIds;

    // The sorted members take their priority from the query, the others stay in place
    const sorted = members.filter(({ order }) => order !== 'none');
    this.sortByIds(sorted, this.sorts().map(({ id }) => id));

    this.orderMembers.next(
      members.map((member) => (member.order === 'none' ? member : sorted.shift()))
    );
  }

  /** The sorts of the query. A time dimension can have one for each granularity. */
  protected sorts(): TSort[] {
    const timeDimensions = this.query.asCubeQuery().timeDimensions || [];
    const ids = this.asArray().map(([name]) => {
      const timeDimension = timeDimensions.find(
        ({ dimension, granularity }) => name === `${dimension}.${granularity}`
      );

      return timeDimension ? timeDimension.dimension : name;
    });

    return this.asArray().map(([name, direction], index) => ({
      id: ids[index],
      name,
      direction,
      isFirst: ids.indexOf(ids[index]) === index,
    }));
  }

  /** Sorts `members` in place by the position of their ids, the missing ones last. */
  protected sortByIds(members: TOrderMember[], ids: string[]) {
    const rank = ({ id }: TOrderMember) => (ids.includes(id) ? ids.indexOf(id) : ids.length);

    members.sort((a, b) => rank(a) - rank(b));
  }

  public setMemberOrder(id: string, order: TOrder) {
    this.orderMembers.next(
      this.orderMembers.getValue().map((orderMember) => {
        if (orderMember.id === id) {
          return {
            ...orderMember,
            order,
          };
        }
        return orderMember;
      })
    );
  }

  public reorder(sourceIndex: number, destinationIndex: number) {
    this.orderMembers.next(
      moveItemInArray(
        this.orderMembers.getValue(),
        sourceIndex,
        destinationIndex
      )
    );
  }

  public of(member: string) {
    return this.sorts().find(({ id }) => id === member)?.direction || 'none';
  }

  public set(order: TQueryOrderObject | TQueryOrderArray) {
    this.query.setPartialQuery({ order });
  }

  public asArray(): TQueryOrderArray {
    if (Array.isArray(this.query.asCubeQuery().order)) {
      return this.query.asCubeQuery().order as TQueryOrderArray;
    }

    return Object.entries(this.query.asCubeQuery().order || {});
  }

  public asObject(): TQueryOrderObject {
    return this.asArray().reduce(
      (memo, [key, value]) => ({ ...memo, [key]: value }),
      {}
    );
  }
}

export class FilterMember {
  public constructor(private query: Query) {}

  private get filters() {
    // TODO: update this type assertion once the QueryBuilder supports logical and/or
    return (this.query.asCubeQuery().filters || []) as (UnaryFilter | BinaryFilter)[];
  }

  public update(by: string | number, updateWith: Partial<Filter>) {
    const filters = this.filters.map((filter, index) => {
      if (index === by || filter.member === by || filter.dimension === by) {
        return {
          ...filter,
          ...updateWith,
        };
      }
      return filter;
    });

    this.query.setPartialQuery({
      filters: filters as Filter[],
    });
  }

  public add(filter: Filter) {
    this.query.setPartialQuery({
      filters: [...this.filters, filter],
    });
  }

  public remove(by: string | number) {
    this.query.setPartialQuery({
      filters: this.filters.filter((filter, index) => {
        if (filter.member === by || filter.dimension === by || index === by) {
          return false;
        }

        return true;
      }),
    });
  }

  public set(filters: Filter[]) {
    this.query.setPartialQuery({
      filters,
    });
  }

  public replace(name: string, replaceWithName: string) {
    this.query.setPartialQuery({
      filters: this.filters.map((filter) => {
        const field = filter.member ? 'member' : 'dimension';
        return filter.member === name || filter.dimension === name
          ? {
            ...filter,
            [field]: replaceWithName,
          }
          : filter;
      }),
    });
  }

  /**
   * The filters with the metadata and the operators of their members, at the
   * same indexes as in the query. An `and` or `or` group has no member: it is
   * `{ and: [...] }` or `{ or: [...] }` with the filters inside resolved.
   */
  public asArray(): any[] {
    return this.resolve(this.query.asCubeQuery().filters || []);
  }

  protected resolve(filters: Filter[]): object[] {
    return filters.map((filter) => {
      if ('and' in filter) {
        return { and: this.resolve(filter.and) };
      }

      if ('or' in filter) {
        return { or: this.resolve(filter.or) };
      }

      const member = filter.member || filter.dimension;

      return {
        ...this.query.meta.resolveMember(member, ['dimensions', 'measures']),
        operators: this.query.meta.filterOperatorsForMember(member, ['dimensions', 'measures']),
        ...filter,
      };
    });
  }
}
