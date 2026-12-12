import { prepareYamlCompiler } from './PrepareCompiler';

describe('Excluding a member excludes its synthetic members', () => {
  const schema = `
cubes:
  - name: orders
    sql_table: orders

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: status
        sql: status
        type: string
        links:
          - name: search
            label: Search
            url: "{status}"
          - name: docs
            label: Docs
            url: "{status}"

      - name: city
        sql: city
        type: string
        links:
          - name: map
            label: Map
            url: "{city}"

    measures:
      - name: amount
        sql: amount
        type: sum
        format:
          sql: "'$,.0f'"

      - name: count
        type: count
`;

  const compile = async (model: string) => {
    const compilers = prepareYamlCompiler(model);
    await compilers.compile();
    return compilers;
  };

  const viewMembers = (compilers: any, viewName: string) => {
    const { config } = compilers.metaTransformer.cubes.find((c: any) => c.config.name === viewName)!;
    return [...config.dimensions, ...config.measures].map((m: any) => m.name);
  };

  describe('in a view', () => {
    it('drops the link dimensions of an excluded dimension', async () => {
      const compilers = await compile(`${schema}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
        excludes:
          - status
`);

      const members = viewMembers(compilers, 'orders_view');
      expect(members).not.toContain('orders_view.status');
      expect(members).not.toContain('orders_view.status___link_search_url');
      expect(members).not.toContain('orders_view.status___link_docs_url');
      expect(members).toContain('orders_view.city');
      expect(members).toContain('orders_view.city___link_map_url');
    });

    it('drops the link dimensions of an excluded dimension with a prefix', async () => {
      const compilers = await compile(`${schema}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        prefix: true
        includes: "*"
        excludes:
          - status
`);

      const members = viewMembers(compilers, 'orders_view');
      expect(members).not.toContain('orders_view.orders_status___link_search_url');
      expect(members).toContain('orders_view.orders_city___link_map_url');
    });

    it('drops the link dimensions and the format measure when excluding several members', async () => {
      const compilers = await compile(`${schema}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
        excludes:
          - status
          - amount
`);

      expect(viewMembers(compilers, 'orders_view').sort()).toEqual([
        'orders_view.city',
        'orders_view.city___link_map_url',
        'orders_view.count',
        'orders_view.id',
      ]);
    });

    it('keeps the link dimensions of a dimension that is not excluded', async () => {
      const compilers = await compile(`${schema}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
        excludes:
          - count
`);

      const members = viewMembers(compilers, 'orders_view');
      expect(members).toContain('orders_view.status___link_search_url');
      expect(members).toContain('orders_view.status___link_docs_url');
    });
  });

  describe('in an access policy', () => {
    const withPolicy = (policy: string) => `${schema}
    access_policy:
${policy}
views:
  - name: orders_view
    cubes:
      - join_path: orders
        includes: "*"
    access_policy:
${policy}
`;

    it('excludes the link dimensions and the format measure with their member', async () => {
      const compilers = await compile(withPolicy(`
      - group: "*"
        member_level:
          includes: "*"
          excludes:
            - status
            - amount
        member_masking:
          includes: "*"
          excludes:
            - status
            - amount
`));

      for (const name of ['orders', 'orders_view']) {
        const [policy] = compilers.cubeEvaluator.cubeFromPath(name).accessPolicy!;
        for (const level of [policy.memberLevel!, policy.memberMasking!]) {
          expect(level.excludesMembers!.slice().sort()).toEqual([
            `${name}.amount`,
            `${name}.amount___format`,
            `${name}.status`,
            `${name}.status___link_docs_url`,
            `${name}.status___link_search_url`,
          ]);
        }
      }
    });

    it('excludes the link dimensions of a member given by its path', async () => {
      const compilers = await compile(`${schema}
    access_policy:
      - group: "*"
        member_level:
          excludes:
            - orders.city
`);

      const [policy] = compilers.cubeEvaluator.cubeFromPath('orders').accessPolicy!;
      expect(policy.memberLevel!.excludesMembers!.slice().sort()).toEqual([
        'orders.city',
        'orders.city___link_map_url',
      ]);
    });

    it('keeps the includes as listed', async () => {
      const compilers = await compile(withPolicy(`
      - group: "*"
        member_level:
          includes:
            - status
`));

      const [policy] = compilers.cubeEvaluator.cubeFromPath('orders').accessPolicy!;
      expect(policy.memberLevel!.includesMembers).toEqual(['orders.status']);
      expect(policy.memberLevel!.excludesMembers).toEqual([]);
    });
  });
});
