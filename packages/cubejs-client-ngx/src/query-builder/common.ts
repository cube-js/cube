import { Query, TQueryOrderArray } from '@cubejs-client/core';
import { BehaviorSubject } from 'rxjs';

function filterOrder(query: Query, keep: (item: TQueryOrderArray[number]) => boolean): Query {
  if (!query?.order) {
    return query;
  }

  const items = Array.isArray(query.order) ? query.order : Object.entries(query.order);
  const kept = items.filter(keep);

  if (kept.length === items.length) {
    return query;
  }

  return { ...query, order: Array.isArray(query.order) ? kept : Object.fromEntries(kept) };
}

/** The API rejects `none`, which the types allow. It means the same as no sort. */
export function withoutNoneOrder(query: Query): Query {
  return filterOrder(query, ([, direction]) => direction !== 'none');
}

function orderableNames(query: Query): string[] {
  return [
    ...(query?.measures || []),
    ...(query?.dimensions || []),
    ...(query?.timeDimensions || []).flatMap(
      ({ dimension, granularity }) => [dimension, `${dimension}.${granularity}`]
    ),
  ];
}

/** Drops the sorts of the members that `oldQuery` has and `query` doesn't. */
export function withoutRemovedOrder(query: Query, oldQuery: Query): Query {
  const names = orderableNames(query);
  const removed = orderableNames(oldQuery).filter((name) => !names.includes(name));

  return filterOrder(query, ([name]) => !removed.includes(name));
}

export class StateSubject<T = any> {
  public subject: BehaviorSubject<T>;

  public constructor(value: T) {
    this.subject = new BehaviorSubject(value);
  }

  public get() {
    return this.subject.getValue();
  }

  public set(value: T) {
    this.subject.next(value);
  }
}
