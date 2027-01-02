import { Query as TCubeQuery } from '@cubejs-client/core';

import { Query } from '../src/query-builder/query';

import { createMeta } from './meta-fixture';

describe('Query', () => {
  let query: Query;

  beforeEach(() => {
    query = new Query(createMeta());
  });

  test('starts empty', () => {
    expect(query.asCubeQuery()).toEqual({});
    expect(query.isPresent()).toBe(false);
  });

  describe('members', () => {
    test('add/replace/set', () => {
      query.measures.add('Orders.count');
      expect(query.asCubeQuery().measures).toEqual(['Orders.count']);
      expect(query.isPresent()).toBe(true);

      query.measures.replace('Orders.count', 'Orders.totalAmount');
      expect(query.asCubeQuery().measures).toEqual(['Orders.totalAmount']);

      query.measures.set(['Orders.count', 'Orders.totalAmount']);
      expect(query.asCubeQuery().measures).toEqual([
        'Orders.count',
        'Orders.totalAmount',
      ]);
    });

    test('remove by name and by index', () => {
      query.dimensions.set(['Orders.status', 'Orders.createdAt']);

      query.dimensions.remove('Orders.status');
      expect(query.asCubeQuery().dimensions).toEqual(['Orders.createdAt']);

      query.dimensions.set(['Orders.status', 'Orders.createdAt']);
      query.dimensions.remove(0);
      expect(query.asCubeQuery().dimensions).toEqual(['Orders.createdAt']);
    });

    test('asArray resolves members against meta', () => {
      query.measures.add('Orders.count');

      expect(query.measures.asArray()).toEqual([
        expect.objectContaining({
          name: 'Orders.count',
          title: 'Orders Count',
        }),
      ]);
    });
  });

  describe('time dimensions', () => {
    test('add, granularity and date range', () => {
      query.timeDimensions.add('Orders.createdAt');
      expect(query.asCubeQuery().timeDimensions).toEqual([
        { dimension: 'Orders.createdAt' },
      ]);

      query.timeDimensions.setGranularity('Orders.createdAt', 'day');
      expect(query.timeDimensions.granularity).toBe('day');

      query.timeDimensions.setDateRange(0, 'last 30 days');
      expect(query.asCubeQuery().timeDimensions).toEqual([
        {
          dimension: 'Orders.createdAt',
          granularity: 'day',
          dateRange: 'last 30 days',
        },
      ]);

      query.timeDimensions.remove('Orders.createdAt');
      expect(query.asCubeQuery().timeDimensions).toEqual([]);
    });
  });

  describe('filters', () => {
    test('add, update, replace and remove', () => {
      query.filters.add({
        member: 'Orders.status',
        operator: 'equals',
        values: ['completed'],
      });
      expect(query.asCubeQuery().filters).toEqual([
        { member: 'Orders.status', operator: 'equals', values: ['completed'] },
      ]);

      query.filters.update('Orders.status', { values: ['shipped'] });
      expect(query.asCubeQuery().filters).toEqual([
        { member: 'Orders.status', operator: 'equals', values: ['shipped'] },
      ]);

      query.filters.replace('Orders.status', 'Orders.count');
      expect(query.asCubeQuery().filters).toEqual([
        { member: 'Orders.count', operator: 'equals', values: ['shipped'] },
      ]);

      query.filters.remove('Orders.count');
      expect(query.asCubeQuery().filters).toEqual([]);
    });

    test('asArray resolves the filters inside and/or groups', () => {
      const status = { member: 'Orders.status', operator: 'equals' as const, values: ['completed'] };
      const count = { member: 'Orders.count', operator: 'gt' as const, values: ['10'] };
      const resolvedStatus = { name: 'Orders.status', title: 'Orders Status', operators: expect.any(Array), ...status };
      const resolvedCount = { name: 'Orders.count', title: 'Orders Count', operators: expect.any(Array), ...count };

      query.filters.set([status, { or: [count, { and: [status, count] }] }]);

      expect(query.filters.asArray()).toEqual([
        expect.objectContaining(resolvedStatus),
        {
          or: [
            expect.objectContaining(resolvedCount),
            { and: [expect.objectContaining(resolvedStatus), expect.objectContaining(resolvedCount)] },
          ],
        },
      ]);
    });
  });

  describe('order', () => {
    test('member order is reflected in the query', () => {
      query.measures.add('Orders.count');

      query.order.setMemberOrder('Orders.count', 'desc');
      expect(query.asCubeQuery().order).toEqual({ 'Orders.count': 'desc' });
      expect(query.order.of('Orders.count')).toBe('desc');
      expect(query.order.asObject()).toEqual({ 'Orders.count': 'desc' });

      query.order.setMemberOrder('Orders.count', 'none');
      expect(query.asCubeQuery().order).toEqual({});
      expect(query.order.of('Orders.count')).toBe('none');
    });

    const sorts = () => Object.entries(query.asCubeQuery().order || {});
    const memberIds = () => query.order.orderMembers.getValue().map(({ id }) => id);

    describe('priority', () => {
      beforeEach(() => {
        query.setQuery({
          measures: ['Orders.count', 'Orders.totalAmount'],
          dimensions: ['Orders.status'],
          order: { 'Orders.count': 'desc', 'Orders.totalAmount': 'asc' },
        });
      });

      test('reorder changes it in the query', () => {
        query.order.reorder(0, 2);

        expect(sorts()).toEqual([['Orders.totalAmount', 'asc'], ['Orders.count', 'desc']]);
        expect(memberIds()).toEqual(['Orders.totalAmount', 'Orders.status', 'Orders.count']);
      });

      test('reorder of a member without a sort applies once it has one', () => {
        const before = query.asCubeQuery();

        query.order.reorder(2, 0);
        expect(query.asCubeQuery()).toBe(before);

        query.order.setMemberOrder('Orders.status', 'asc');
        expect(sorts().map(([id]) => id)).toEqual(['Orders.status', 'Orders.count', 'Orders.totalAmount']);
      });

      test('setMemberOrder keeps the one set with order.set', () => {
        query.order.set({ 'Orders.status': 'asc', 'Orders.count': 'desc' });
        expect(memberIds()).toEqual(['Orders.status', 'Orders.totalAmount', 'Orders.count']);

        query.order.setMemberOrder('Orders.count', 'asc');

        expect(sorts()).toEqual([['Orders.status', 'asc'], ['Orders.count', 'asc']]);
      });

      test('members without an explicit priority sort in the order of the query', () => {
        query.order.set({ 'Orders.totalAmount': 'asc' });

        query.order.setMemberOrder('Orders.count', 'asc');

        expect(sorts().map(([id]) => id)).toEqual(['Orders.count', 'Orders.totalAmount']);
        expect(memberIds()).toEqual(['Orders.count', 'Orders.totalAmount', 'Orders.status']);
      });
    });

    describe('passed to setQuery', () => {
      const base: TCubeQuery = {
        measures: ['Orders.count'],
        timeDimensions: [{ dimension: 'Orders.createdAt', granularity: 'month' }],
      };

      test.each<[string, TCubeQuery['order']]>([
        ['an array of pairs', [['Orders.createdAt', 'asc'], ['Orders.count', 'desc']]],
        ['a name with a granularity', { 'Orders.createdAt.month': 'asc', 'Orders.count': 'desc' }],
        ['a member that is not in the query', { 'Orders.status': 'asc', 'Orders.count': 'desc' }],
        ['an empty array', []],
      ])('%s stays as it is and is emitted once', (_, order) => {
        const value = { ...base, order };
        const copy = JSON.parse(JSON.stringify(value));
        const emitted: TCubeQuery[] = [];
        query.subject.subscribe((next) => emitted.push(next));
        emitted.length = 0;

        query.setQuery(value);

        expect(value).toEqual(copy);
        expect(query.asCubeQuery()).toBe(value);
        expect(emitted).toEqual([copy]);
      });

      test('an array of pairs works with the order methods and stays an array', () => {
        query.setQuery({ ...base, order: [['Orders.createdAt', 'asc'], ['Orders.count', 'desc']] });

        expect(query.order.of('Orders.count')).toBe('desc');
        expect(memberIds()).toEqual(['Orders.createdAt', 'Orders.count']);

        query.order.setMemberOrder('Orders.count', 'asc');
        expect(query.asCubeQuery().order).toEqual([['Orders.createdAt', 'asc'], ['Orders.count', 'asc']]);

        query.order.reorder(0, 1);
        expect(query.asCubeQuery().order).toEqual([['Orders.count', 'asc'], ['Orders.createdAt', 'asc']]);

        query.measures.remove('Orders.count');
        expect(query.asCubeQuery().order).toEqual([['Orders.createdAt', 'asc']]);
      });

      test('a name with a granularity is the sort of its time dimension', () => {
        query.setQuery({ ...base, order: { 'Orders.createdAt.month': 'asc', 'Orders.count': 'desc' } });

        expect(query.order.of('Orders.createdAt')).toBe('asc');
        expect(memberIds()).toEqual(['Orders.createdAt', 'Orders.count']);

        query.order.setMemberOrder('Orders.createdAt', 'desc');
        query.setLimit(10);
        expect(sorts()).toEqual([['Orders.createdAt.month', 'desc'], ['Orders.count', 'desc']]);

        query.order.reorder(0, 1);
        expect(sorts()).toEqual([['Orders.count', 'desc'], ['Orders.createdAt.month', 'desc']]);

        query.timeDimensions.setGranularity('Orders.createdAt', 'day');
        expect(sorts()).toEqual([['Orders.count', 'desc']]);
      });

      describe('with two sorts on one time dimension', () => {
        const timeDimensions = [
          { dimension: 'Orders.createdAt', granularity: 'month' },
          { dimension: 'Orders.createdAt', granularity: 'day' },
        ];
        const order = { 'Orders.createdAt.month': 'desc', 'Orders.createdAt.day': 'asc' } as const;

        test.each<[string, TCubeQuery['order']]>([
          ['two granularities', order],
          ['a plain name and a granularity', { 'Orders.createdAt': 'asc', 'Orders.createdAt.month': 'desc' }],
        ])('setQuery keeps %s', (_, given) => {
          const value = { ...base, timeDimensions, order: given };

          query.setQuery(value);

          expect(query.asCubeQuery()).toBe(value);
          expect(query.order.of('Orders.createdAt')).toBe(Object.values(given || {})[0]);
        });

        test('a change to another member keeps both', () => {
          query.setQuery({ ...base, timeDimensions, order });

          query.order.setMemberOrder('Orders.count', 'desc');

          expect(sorts()).toEqual([
            ['Orders.count', 'desc'],
            ['Orders.createdAt.month', 'desc'],
            ['Orders.createdAt.day', 'asc'],
          ]);
        });

        test('a change to the time dimension changes the first one, and "none" removes both', () => {
          query.setQuery({ ...base, timeDimensions, order });

          query.order.setMemberOrder('Orders.createdAt', 'asc');
          expect(sorts()).toEqual([['Orders.createdAt.month', 'asc'], ['Orders.createdAt.day', 'asc']]);

          query.order.setMemberOrder('Orders.createdAt', 'none');
          expect(sorts()).toEqual([]);
          expect(query.order.of('Orders.createdAt')).toBe('none');
        });
      });

      test('the sort of a member that is not in the query keeps its place', () => {
        query.setQuery({ ...base, order: { 'Orders.status': 'asc', 'Orders.count': 'desc' } });

        query.order.setMemberOrder('Orders.count', 'asc');
        query.order.setMemberOrder('Orders.createdAt', 'asc');

        expect(sorts()).toEqual([['Orders.status', 'asc'], ['Orders.count', 'asc'], ['Orders.createdAt', 'asc']]);
      });

      test('"none" is removed, since the API rejects it', () => {
        const order = { 'Orders.createdAt': 'asc', 'Orders.count': 'none' } as const;

        query.setQuery({ ...base, order });
        expect(query.asCubeQuery().order).toEqual({ 'Orders.createdAt': 'asc' });

        query.order.set(Object.entries(order));
        expect(query.asCubeQuery().order).toEqual([['Orders.createdAt', 'asc']]);
        expect(order['Orders.count']).toBe('none');
      });
    });

    test('removing a member removes its sort in the same change', () => {
      query.setQuery({
        measures: ['Orders.count'],
        dimensions: ['Orders.status'],
        order: { 'Orders.status': 'asc', 'Orders.count': 'desc' },
      });
      const emitted: TCubeQuery[] = [];
      query.subject.subscribe((next) => emitted.push(next));
      emitted.length = 0;

      query.dimensions.remove('Orders.status');

      expect(emitted).toEqual([{ measures: ['Orders.count'], dimensions: [], order: { 'Orders.count': 'desc' } }]);
    });
  });

  test('setLimit', () => {
    query.setLimit(100);
    expect(query.asCubeQuery().limit).toBe(100);
  });

  test('onBeforeChange callback rewrites the new query', () => {
    const onBeforeChange = jest.fn((newQuery) => ({ ...newQuery, limit: 10 }));
    const q = new Query(createMeta(), onBeforeChange);

    q.setQuery({ measures: ['Orders.count'] });

    expect(onBeforeChange).toHaveBeenCalled();
    expect(q.asCubeQuery()).toEqual({ measures: ['Orders.count'], limit: 10 });
  });
});
