import { prepareJsCompiler, prepareYamlCompiler } from './PrepareCompiler';

const CUBES = `
cubes:
  - name: orders
    sql_table: orders
    member_sets:
      - name: order_details
        members: [id, created_at, status]
      - name: with_city
        members: [order_details, users.city]
    joins:
      - name: users
        relationship: many_to_one
        sql: "{CUBE}.user_id = {users.id}"
      - name: line_items
        relationship: one_to_many
        sql: "{CUBE}.id = {line_items.order_id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: created_at
        sql: created_at
        type: time
      - name: status
        sql: status
        type: string
    measures:
      - name: count
        type: count
      - name: total_amount
        sql: amount
        type: sum
        drill_members: [id, status]
        drill_queries:
          - name: recent_orders
            title: Recent orders
            icon: clock
            members: [order_details]
            order: { created_at: desc }
            limit: 50
          - name: completed_only
            members: [order_details, total_amount]
            filters: [{ member: status, operator: equals, values: [completed] }]
          - name: by_city
            members: [users.city, total_amount]
            order: { users.city: asc }
          - name: by_product
            members: [line_items.products.name, total_amount]

  - name: users
    sql_table: users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
      - name: name
        sql: name
        type: string
      - name: email
        sql: email
        type: string
    measures:
      - name: count
        type: count

  - name: line_items
    sql_table: line_items
    joins:
      - name: products
        relationship: many_to_one
        sql: "{CUBE}.product_id = {products.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: count
        type: count

  - name: products
    sql_table: products
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: name
        sql: name
        type: string

  - name: unrelated
    sql_table: unrelated
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
`;

const measureMeta = (compilers: any, cube: string, measure: string) => compilers.metaTransformer.cubes
  .find((c: any) => c.config.name === cube).config.measures
  .find((m: any) => m.name === `${cube}.${measure}`);

describe('Drill queries', () => {
  it('lists cube drill queries in meta, member sets expanded', async () => {
    const compilers = prepareYamlCompiler(CUBES);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries).toEqual([
      {
        name: 'recent_orders',
        title: 'Recent orders',
        icon: 'clock',
        members: ['orders.id', 'orders.created_at', 'orders.status'],
        membersGrouped: { dimensions: ['orders.id', 'orders.created_at', 'orders.status'], measures: [] },
        order: { 'orders.created_at': 'desc' },
        limit: 50,
      },
      {
        name: 'completed_only',
        title: 'Completed Only',
        members: ['orders.id', 'orders.created_at', 'orders.status', 'orders.total_amount'],
        membersGrouped: {
          dimensions: ['orders.id', 'orders.created_at', 'orders.status'],
          measures: ['orders.total_amount'],
        },
        filters: [{ member: 'orders.status', operator: 'equals', values: ['completed'] }],
      },
      {
        name: 'by_city',
        title: 'By City',
        members: ['users.city', 'orders.total_amount'],
        membersGrouped: { dimensions: ['users.city'], measures: ['orders.total_amount'] },
        order: { 'users.city': 'asc' },
      },
      {
        name: 'by_product',
        title: 'By Product',
        members: ['products.name', 'orders.total_amount'],
        membersGrouped: { dimensions: ['products.name'], measures: ['orders.total_amount'] },
      },
    ]);
  });

  it('keeps camelizing members named order outside drill queries', async () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: line_items
    sql_table: line_items
    dimensions:
      - name: order
        sql: order_id
        type: number
        primary_key: true
    measures:
      - name: total
        sql: amount
        type: sum
        drill_queries:
          - name: by_order
            members: [order, total]
            order: { order: asc }
`);
    await compilers.compile();

    expect(compilers.cubeEvaluator.cubeFromPath('line_items').dimensions.order.primaryKey).toBe(true);
    expect(measureMeta(compilers, 'line_items', 'total').drillQueries[0].order).toEqual({ 'line_items.order': 'asc' });
  });

  it('leaves the meta of measures without drill queries unchanged', async () => {
    const compilers = prepareYamlCompiler(CUBES);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'count')).not.toHaveProperty('drillQueries');
    expect(measureMeta(compilers, 'orders', 'total_amount').drillMembers).toEqual(['orders.id', 'orders.status']);
  });

  it('compiles drill queries and member sets written in JS as references', async () => {
    const compilers = prepareJsCompiler(`
      cube('users', {
        sql_table: 'users',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          city: { sql: 'city', type: 'string' },
        },
      });

      cube('orders', {
        sql_table: 'orders',
        memberSets: [
          { name: 'details', members: [id, CUBE.status] },
        ],
        joins: {
          users: { relationship: 'many_to_one', sql: \`\${CUBE}.user_id = \${users.id}\` },
        },
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          status: { sql: 'status', type: 'string' },
        },
        measures: {
          total: {
            sql: 'amount',
            type: 'sum',
            drillQueries: [{
              name: 'by_city',
              members: [details, users.city, total],
              order: [[total, 'desc']],
              limit: 10,
              filters: [{ member: status, operator: 'notEquals', values: ['cancelled'] }],
            }],
          },
        },
      });
    `);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total').drillQueries).toEqual([{
      name: 'by_city',
      title: 'By City',
      members: ['orders.id', 'orders.status', 'users.city', 'orders.total'],
      membersGrouped: { dimensions: ['orders.id', 'orders.status', 'users.city'], measures: ['orders.total'] },
      order: { 'orders.total': 'desc' },
      limit: 10,
      filters: [{ member: 'orders.status', operator: 'notEquals', values: ['cancelled'] }],
    }]);
  });

  it('keeps module constants in JS drill query members as written', async () => {
    const compilers = prepareJsCompiler(`
      const DETAIL = ['id', 'status'];

      cube('orders', {
        sql_table: 'orders',
        memberSets: [{ name: 'details', members: DETAIL }],
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          status: { sql: 'status', type: 'string' },
        },
        measures: {
          total: {
            sql: 'amount',
            type: 'sum',
            drillQueries: [
              { name: 'shared', members: DETAIL },
              { name: 'spread', members: [...DETAIL, total] },
              { name: 'from_set', members: [details] },
            ],
          },
        },
      });
    `);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total').drillQueries.map((q: any) => [q.name, q.members])).toEqual([
      ['shared', ['orders.id', 'orders.status']],
      ['spread', ['orders.id', 'orders.status', 'orders.total']],
      ['from_set', ['orders.id', 'orders.status']],
    ]);
  });

  it('keeps JS values in filters as written, references only in filter members', async () => {
    const compilers = prepareJsCompiler(`
      const COMPLETED = 'completed';

      cube('orders', {
        sql_table: 'orders',
        dimensions: {
          id: { sql: 'id', type: 'number', primaryKey: true },
          status: { sql: 'status', type: 'string' },
        },
        measures: {
          total: {
            sql: 'amount',
            type: 'sum',
            drillQueries: [{
              name: 'done',
              members: [id],
              filters: [
                { member: status, operator: 'equals', values: [COMPLETED] },
                { and: [{ member: CUBE.status, operator: 'notEquals', values: [\`\${COMPLETED}_late\`] }] },
              ],
            }],
          },
        },
      });
    `);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total').drillQueries[0].filters).toEqual([
      { member: 'orders.status', operator: 'equals', values: ['completed'] },
      { and: [{ member: 'orders.status', operator: 'notEquals', values: ['completed_late'] }] },
    ]);
  });

  describe('views', () => {
    const VIEWS = `${CUBES}
views:
  - name: customer_details
    member_sets:
      - name: contact
        members: [name, email, city]
    cubes:
      - join_path: users
        includes: [name, email, city]

  - name: orders_overview
    cubes:
      - join_path: orders
        includes:
          - status
          - created_at
          - name: total_amount
            drill_queries:
              - name: recent_orders
                members: [created_at, status, total_amount]
                order: { created_at: desc }
                limit: 50
              - name: top_customers
                icon: users
                members: [customer_details.contact, total_amount]
                order: { total_amount: desc }
                limit: 10
`;

    it('inherits, overrides and defines drill queries', async () => {
      const compilers = prepareYamlCompiler(VIEWS);
      await compilers.compile();

      const { drillQueries } = measureMeta(compilers, 'orders_overview', 'total_amount');
      // `by_city` and `by_product` keep only the measure: the view includes neither city nor product name
      expect(drillQueries.map((q: any) => q.name))
        .toEqual(['recent_orders', 'completed_only', 'by_city', 'by_product', 'top_customers']);

      // Overridden by the view
      expect(drillQueries[0]).toEqual({
        name: 'recent_orders',
        title: 'Recent Orders',
        members: ['orders_overview.created_at', 'orders_overview.status', 'orders_overview.total_amount'],
        membersGrouped: {
          dimensions: ['orders_overview.created_at', 'orders_overview.status'],
          measures: ['orders_overview.total_amount'],
        },
        order: { 'orders_overview.created_at': 'desc' },
        limit: 50,
      });

      // Inherited without `id`, which the view doesn't include
      expect(drillQueries[1]).toEqual({
        name: 'completed_only',
        title: 'Completed Only',
        members: ['orders_overview.created_at', 'orders_overview.status', 'orders_overview.total_amount'],
        membersGrouped: {
          dimensions: ['orders_overview.created_at', 'orders_overview.status'],
          measures: ['orders_overview.total_amount'],
        },
        filters: [{ member: 'orders_overview.status', operator: 'equals', values: ['completed'] }],
      });

      // Defined in the view, naming a member set of another view
      expect(drillQueries[4]).toEqual({
        name: 'top_customers',
        title: 'Top Customers',
        icon: 'users',
        members: ['customer_details.name', 'customer_details.email', 'customer_details.city', 'orders_overview.total_amount'],
        membersGrouped: {
          dimensions: ['customer_details.name', 'customer_details.email', 'customer_details.city'],
          measures: ['orders_overview.total_amount'],
        },
        order: { 'orders_overview.total_amount': 'desc' },
        limit: 10,
      });
    });

    it('maps inherited members by exact join path', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: by_path
    cubes:
      - join_path: orders
        includes: [total_amount, status]
      - join_path: orders.users
        prefix: true
        includes: [city]
      - join_path: orders.line_items.products
        prefix: true
        includes: [name]

  - name: other_path
    cubes:
      - join_path: orders
        includes: [total_amount, status]
      - join_path: orders.line_items.products
        includes: [name]
      - join_path: products
        prefix: true
        includes: [id]
`);
      await compilers.compile();

      const names = (view: string) => measureMeta(compilers, view, 'total_amount').drillQueries
        .map((q: any) => [q.name, q.members]);

      expect(names('by_path')).toEqual([
        ['completed_only', ['by_path.status', 'by_path.total_amount']],
        ['by_city', ['by_path.users_city', 'by_path.total_amount']],
        ['by_product', ['by_path.products_name', 'by_path.total_amount']],
      ]);
      // `users.city` isn't included at all, `recent_orders` loses its sort while
      // it has a limit, and `by_city` has only the measure left
      expect(names('other_path')).toEqual([
        ['completed_only', ['other_path.status', 'other_path.total_amount']],
        ['by_city', ['other_path.total_amount']],
        ['by_product', ['other_path.name', 'other_path.total_amount']],
      ]);
    });

    it('passes drill queries on through a view that includes another view', async () => {
      const compilers = prepareYamlCompiler(`${VIEWS}
  - name: sales
    cubes:
      - join_path: orders_overview
        includes: [total_amount, status, created_at]
`);
      await compilers.compile();

      const { drillQueries } = measureMeta(compilers, 'sales', 'total_amount');
      // The members of `top_customers` in another view are dropped, as members `sales` doesn't include
      expect(drillQueries.map((q: any) => q.name))
        .toEqual(['recent_orders', 'completed_only', 'by_city', 'by_product', 'top_customers']);
      // Overridden by `orders_overview`
      expect(drillQueries[0]).toMatchObject({
        name: 'recent_orders',
        members: ['sales.created_at', 'sales.status', 'sales.total_amount'],
        order: { 'sales.created_at': 'desc' },
        limit: 50,
      });
      // Inherited by `orders_overview` from the cube
      expect(drillQueries[1]).toMatchObject({
        name: 'completed_only',
        members: ['sales.created_at', 'sales.status', 'sales.total_amount'],
        filters: [{ member: 'sales.status', operator: 'equals', values: ['completed'] }],
      });
      expect(drillQueries[4]).toMatchObject({ name: 'top_customers', members: ['sales.total_amount'] });
    });

    it('passes on the drill queries of a measure defined in the included view', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: orders_overview
    cubes:
      - join_path: orders
        includes: [total_amount, count, status]
    measures:
      - name: avg_amount
        sql: "{CUBE.total_amount} / {CUBE.count}"
        type: number
        drill_queries:
          - name: by_status
            members: [status, avg_amount]

  - name: sales
    cubes:
      - join_path: orders_overview
        includes: [avg_amount, status]
`);
      await compilers.compile();

      expect(measureMeta(compilers, 'sales', 'avg_amount').drillQueries).toEqual([
        expect.objectContaining({ name: 'by_status', members: ['sales.status', 'sales.avg_amount'] }),
      ]);
    });

    it('skips an inherited drill query whose filter member is missing', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: no_status
    cubes:
      - join_path: orders
        includes: [total_amount, id, created_at]
`);
      await compilers.compile();

      expect(measureMeta(compilers, 'no_status', 'total_amount').drillQueries.map((q: any) => q.name))
        .toEqual(['recent_orders', 'by_city', 'by_product']);
    });

    it('fails on a drill query naming members that cannot be joined', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: lonely
    cubes:
      - join_path: unrelated
        includes: [id]

  - name: orders_overview
    cubes:
      - join_path: orders
        includes:
          - name: total_amount
            drill_queries:
              - name: unrelated_rows
                members: [lonely.id, total_amount]
`);
      await expect(compilers.compile()).rejects.toThrow(/names members that can't be joined \('orders', 'unrelated'\): Can't find join path/);
    });

    it('fails on a drill query of a measure defined in a view naming members that cannot be joined', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: lonely
    cubes:
      - join_path: unrelated
        includes: [id]

  - name: orders_overview
    cubes:
      - join_path: orders
        includes: [total_amount, count]
    measures:
      - name: avg_amount
        sql: "{CUBE.total_amount} / {CUBE.count}"
        type: number
        drill_queries:
          - name: unrelated_rows
            members: [lonely.id, avg_amount]
`);
      await expect(compilers.compile()).rejects.toThrow(/names members that can't be joined \('orders', 'unrelated'\): Can't find join path/);
    });
  });

  describe('aliased joins', () => {
    const ALIASED = `
cubes:
  - name: orders
    sql_table: orders
    member_sets:
      - name: parties
        members: [buyer.city, seller.city]
    joins:
      - name: users
        alias: buyer
        relationship: many_to_one
        sql: "{CUBE}.buyer_id = {buyer.id}"
      - name: users
        alias: seller
        relationship: many_to_one
        sql: "{CUBE}.seller_id = {seller.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
    measures:
      - name: total_amount
        sql: amount
        type: sum
        drill_queries:
          - name: by_parties
            members: [parties, total_amount]
          - name: by_id
            members: [id, total_amount]

  - name: users
    sql_table: users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: city
        sql: city
        type: string
`;

    it('names members through an alias by their alias path, and maps them through the alias in views', async () => {
      const compilers = prepareYamlCompiler(`${ALIASED}
views:
  - name: deals
    cubes:
      - join_path: orders
        includes: [total_amount]
      - join_path: orders.buyer
        prefix: true
        includes: [city]
      - join_path: orders.seller
        prefix: true
        includes: [city]
`);
      await compilers.compile();

      // Both are `users.city`, but through different aliases
      expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries[0]).toEqual({
        name: 'by_parties',
        title: 'By Parties',
        members: ['orders.buyer.city', 'orders.seller.city', 'orders.total_amount'],
        membersGrouped: {
          dimensions: ['orders.buyer.city', 'orders.seller.city'],
          measures: ['orders.total_amount'],
        },
      });
      expect(measureMeta(compilers, 'deals', 'total_amount').drillQueries.map((q: any) => [q.name, q.members]))
        .toEqual([
          ['by_parties', ['deals.buyer_city', 'deals.seller_city', 'deals.total_amount']],
          ['by_id', ['deals.total_amount']],
        ]);
    });

    it('lets a view drill query name a view member included through an alias', async () => {
      const compilers = prepareYamlCompiler(`${ALIASED}
views:
  - name: deals
    cubes:
      - join_path: orders
        includes:
          - name: total_amount
            drill_queries:
              - name: by_buyer_city
                members: [buyer_city, total_amount]
      - join_path: orders.buyer
        prefix: true
        includes: [city]
`);
      await compilers.compile();

      expect(measureMeta(compilers, 'deals', 'total_amount').drillQueries.find((q: any) => q.name === 'by_buyer_city').members)
        .toEqual(['deals.buyer_city', 'deals.total_amount']);
    });

    it('lets a view name alias paths and cube member sets that go through an alias', async () => {
      const compilers = prepareYamlCompiler(`${ALIASED}
views:
  - name: deals
    cubes:
      - join_path: orders
        includes:
          - name: total_amount
            drill_queries:
              - name: own_parties
                members: [orders.parties, total_amount]
              - name: buyer_only
                members: [orders.buyer.city, total_amount]
                order: { orders.buyer.city: asc }
`);
      await compilers.compile();

      const own = measureMeta(compilers, 'deals', 'total_amount').drillQueries
        .filter((q: any) => q.name !== 'by_parties' && q.name !== 'by_id');
      expect(own).toEqual([
        {
          name: 'own_parties',
          title: 'Own Parties',
          members: ['orders.buyer.city', 'orders.seller.city', 'deals.total_amount'],
          membersGrouped: {
            dimensions: ['orders.buyer.city', 'orders.seller.city'],
            measures: ['deals.total_amount'],
          },
        },
        {
          name: 'buyer_only',
          title: 'Buyer Only',
          members: ['orders.buyer.city', 'deals.total_amount'],
          membersGrouped: { dimensions: ['orders.buyer.city'], measures: ['deals.total_amount'] },
          order: { 'orders.buyer.city': 'asc' },
        },
      ]);
    });

    it('fails on a view name that is a join path without an alias', async () => {
      const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: orders_overview
    cubes:
      - join_path: orders
        includes:
          - name: total_amount
            drill_queries:
              - name: plain_path
                members: [orders.users.city, total_amount]
`);
      await expect(compilers.compile()).rejects.toThrow(/reaches 'users.city' through a join path of cube 'orders'/);
    });
  });

  it('fails on a view drill query naming a cube member set with join paths', async () => {
    const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: orders_overview
    cubes:
      - join_path: orders
        includes:
          - name: total_amount
            drill_queries:
              - name: with_city
                members: [orders.with_city, total_amount]
`);
    await expect(compilers.compile()).rejects.toThrow(/reaches 'users.city' through a join path of cube 'orders'/);
  });

  it.each([
    ['a date', '2024-01-01'],
    ['a midnight timestamp with an offset', '2024-03-10T05:00:00+05:00'],
  ])('fails on %s unquoted in filter values', async (_title, value) => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'filters: [{ member: status, operator: equals, values: [completed] }]',
      `filters: [{ member: created_at, operator: afterDate, values: [${value}] }]`
    ));
    await expect(compilers.compile()).rejects.toThrow(/Quote the date .* in drill query filter values/);
  });

  it('accepts the list form of order in YAML', async () => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'order: { created_at: desc }',
      'order: [[created_at, desc], [id, asc]]'
    ));
    await compilers.compile();
    const [recent] = measureMeta(compilers, 'orders', 'total_amount').drillQueries;
    expect(recent.order).toEqual({ 'orders.created_at': 'desc', 'orders.id': 'asc' });
  });

  it('accepts string operators on a switch dimension', async () => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      `      - name: status
        sql: status
        type: string
    measures:`,
      `      - name: status
        sql: status
        type: string
      - name: currency
        type: switch
        values: [USD, EUR]
    measures:`
    ).replace(
      'filters: [{ member: status, operator: equals, values: [completed] }]',
      'filters: [{ member: currency, operator: startsWith, values: [U] }]'
    ));
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries[1].filters).toEqual([
      { member: 'orders.currency', operator: 'startsWith', values: ['U'] },
    ]);
  });

  it.each([
    ['in', '[completed, shipped]', ['completed', 'shipped']],
    ['notIn', '[completed, shipped]', ['completed', 'shipped']],
    ['equals', '[completed, null]', ['completed', null]],
  ])('accepts %s with values %s', async (operator, yamlValues, values) => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'filters: [{ member: status, operator: equals, values: [completed] }]',
      `filters: [{ member: status, operator: ${operator}, values: ${yamlValues} }]`
    ));
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries[1].filters).toEqual([
      { member: 'orders.status', operator, values },
    ]);
  });

  it('accepts onTheDate on a time dimension', async () => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'filters: [{ member: status, operator: equals, values: [completed] }]',
      'filters: [{ member: created_at, operator: onTheDate, values: [\'2024-01-01\'] }]'
    ));
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries[1].filters).toEqual([
      { member: 'orders.created_at', operator: 'onTheDate', values: ['2024-01-01'] },
    ]);
  });

  it('keeps quoted dates and timestamps in filter values as written', async () => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'filters: [{ member: status, operator: equals, values: [completed] }]',
      'filters: [{ member: created_at, operator: inDateRange, values: [\'2024-01-01\', \'2024-12-31T10:30:00+05:00\'] }]'
    ));
    await compilers.compile();

    expect(measureMeta(compilers, 'orders', 'total_amount').drillQueries[1].filters).toEqual([
      { member: 'orders.created_at', operator: 'inDateRange', values: ['2024-01-01', '2024-12-31T10:30:00+05:00'] },
    ]);
  });

  it('fails on drill queries in the include of a dimension', async () => {
    const compilers = prepareYamlCompiler(`${CUBES}
views:
  - name: orders_overview
    cubes:
      - join_path: orders
        includes:
          - name: status
            drill_queries:
              - name: q
                members: [status]
`);
    await expect(compilers.compile()).rejects.toThrow(/Drill queries can be defined only on measures, but 'status' isn't one/);
  });

  it('accepts the name of an extended cube in its drill queries', async () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: orders_base
    sql_table: orders
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
    measures:
      - name: total
        sql: amount
        type: sum
        drill_queries:
          - name: by_status
            members: [orders_base.status, total]

  - name: orders_eu
    extends: orders_base
`);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders_eu', 'total').drillQueries[0].members)
      .toEqual(['orders_eu.status', 'orders_eu.total']);
  });

  it('inherits the member sets of an extended cube', async () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: orders_base
    sql_table: orders
    member_sets:
      - name: details
        members: [id, status]
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
    measures:
      - name: total
        sql: amount
        type: sum
        drill_queries:
          - name: recent
            members: [details]

  - name: orders_eu
    extends: orders_base
    member_sets:
      - name: eu_details
        members: [details, total]
    measures:
      - name: eu_total
        sql: amount
        type: sum
        drill_queries:
          - name: eu
            members: [eu_details]
`);
    await compilers.compile();

    expect(measureMeta(compilers, 'orders_eu', 'total').drillQueries[0].members)
      .toEqual(['orders_eu.id', 'orders_eu.status']);
    expect(measureMeta(compilers, 'orders_eu', 'eu_total').drillQueries[0].members)
      .toEqual(['orders_eu.id', 'orders_eu.status', 'orders_eu.total']);
  });

  it.each([
    ['directly', 'users.city'],
    ['through a member set', 'with_city'],
  ])('fails on a cube drill query reaching one member through two join paths, %s', async (_title, first) => {
    const compilers = prepareYamlCompiler(CUBES.replace(
      'members: [line_items.products.name, total_amount]',
      'members: [line_items.products.name, line_items.products.name, total_amount]\n' +
      '          - name: two_paths\n' +
      `            members: [${first}, line_items.users.city]`
    ).replace(
      `    joins:
      - name: products
        relationship: many_to_one`,
      `    joins:
      - name: users
        relationship: many_to_one
        sql: "{CUBE}.user_id = {users.id}"
      - name: products
        relationship: many_to_one`
    ));
    await expect(compilers.compile()).rejects.toThrow(
      /names 'users.city' twice, as 'users.city' and 'line_items.users.city'/
    );
  });

  describe('validation', () => {
    const withDrillQueries = (drillQueries: string, extra = '') => `
cubes:
  - name: orders
    sql_table: orders
${extra}
    joins:
      - name: users
        relationship: many_to_one
        sql: "{CUBE}.user_id = {users.id}"
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
      - name: status
        sql: status
        type: string
      - name: created_at
        sql: created_at
        type: time
    measures:
      - name: total
        sql: amount
        type: sum
        drill_queries:
${drillQueries}

  - name: users
    sql_table: users
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

  - name: other
    sql_table: other
    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

views:
  - name: users_view
    cubes:
      - join_path: users
        includes: [id]
`;

    it.each([
      ['a duplicate name', `
          - name: q
            members: [id]
          - name: q
            members: [status]`, /more than one drill query named 'q'/],
      ['no members', `
          - name: q`, /drillQueries\[0\]\.members\) is required/],
      ['an unknown key', `
          - name: q
            members: [id]
            sort: { id: asc }`, /drillQueries\[0\]\.sort = \[object Object\]\) is not allowed/],
      ['a bad limit', `
          - name: q
            members: [id]
            limit: 0`, /drillQueries\[0\]\.limit = 0\) must be greater than or equal to 1/],
      ['a fractional limit', `
          - name: q
            members: [id]
            limit: 2.5`, /limit must be a positive integer, found 2.5/],
      ['a bad icon', `
          - name: q
            members: [id]
            icon: Bad Icon`, /Tabler icon name/],
      ['an unknown member', `
          - name: q
            members: [nope]`, /'nope' is not a member or member set of cube 'orders'/],
      ['a view', `
          - name: q
            members: [users_view.id]`, /names view 'users_view'/],
      ['an unreachable cube', `
          - name: q
            members: [other.id]`, /can't be reached by joins: cube 'orders' has no join 'other'/],
      ['an order member outside members', `
          - name: q
            members: [id]
            order: { status: asc }`, /orders by 'status', which is not in its members/],
      ['an operator that does not fit the type', `
          - name: q
            members: [id]
            filters: [{ member: created_at, operator: contains, values: [x] }]`, /operator 'contains' doesn't fit 'orders.created_at' of type time/],
      ['an unknown operator', `
          - name: q
            members: [id]
            filters: [{ member: status, operator: unknownOp, values: [x] }]`, /unknown filter operator 'unknownOp'/],
      ['a filter value that is not a string, number or boolean', `
          - name: q
            members: [id]
            filters: [{ member: status, operator: equals, values: [{ a: 1 }] }]`, /values of 'orders.status' must be strings, numbers, booleans or null/],
    ])('fails on %s', async (_title, drillQueries, error) => {
      const compilers = prepareYamlCompiler(withDrillQueries(drillQueries));
      await expect(compilers.compile()).rejects.toThrow(error);
    });

    it.each([
      ['a cycle', `
      - name: a
        members: [b]
      - name: b
        members: [a]`, /includes itself/],
      ['a member name', `
      - name: status
        members: [id]`, /has the name of a member of 'orders'/],
      ['a duplicate name', `
      - name: details
        members: [id]
      - name: details
        members: [status]`, /Member set 'orders.details' is defined more than once/],
      ['an unknown member', `
      - name: a
        members: [nope]`, /Member set 'orders.a': 'nope' is not a member or member set/],
    ])('fails on a member set with %s', async (_title, sets, error) => {
      const compilers = prepareYamlCompiler(withDrillQueries(`
          - name: q
            members: [id]`, `    member_sets:${sets}`));
      await expect(compilers.compile()).rejects.toThrow(error);
    });
  });
});
