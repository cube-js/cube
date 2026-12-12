import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import type { BaseDbRunner } from './BaseDbRunner';
import type { DialectClass } from '../../../src/compiler/PrepareCompiler';

// The SELECT without FROM runs on every dialect with a runner here.
const linksParamsSchema = `
cubes:
  - name: users
    sql: >
      SELECT 1 AS id, 'United States' AS country UNION ALL
      SELECT 2 AS id, 'A&B=C+D' AS country UNION ALL
      SELECT 3 AS id, NULL AS country UNION ALL
      SELECT 4 AS id, 'abcdefghijklmnopqrstuvwxyz0123456789 long' AS country

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true
        public: true

      - name: country
        sql: country
        type: string
        links:
          - name: overview
            label: Country overview
            dashboard: country-overview
            params:
              - key: users_view.country
                value: "{country}"
              - key: id
                value: "{id}"
`;

const base = '/dashboard/country-overview?users_view.country=';

export const expectedLinkAddresses = [
  { id: 1, url: `${base}United%20States&id=1` },
  { id: 2, url: `${base}A%26B%3DC%2BD&id=2` },
  // A NULL value makes the whole address NULL, so no link is rendered.
  { id: 3, url: null },
  // Longer than SQL Server's default VARCHAR length of 30.
  { id: 4, url: `${base}abcdefghijklmnopqrstuvwxyz0123456789%20long&id=4` },
];

export async function queryLinkAddresses(dbRunner: Pick<BaseDbRunner, 'testQuery'>, QueryClass: DialectClass) {
  const compilers = prepareYamlCompiler(linksParamsSchema);
  await compilers.compile();

  const query = compilers.createQuery(QueryClass, {
    dimensions: ['users.id', 'users.country___link_overview_url'],
    // A bound param: drivers that bind client-side must leave the `?` of the address alone.
    filters: [{ member: 'users.id', operator: 'gte', values: ['1'] }],
    order: [{ id: 'users.id', desc: false }],
  });
  const rows: Record<string, unknown>[] = await dbRunner.testQuery(query.buildSqlAndParams());

  return rows.map((row) => ({
    id: Number(row.users__id),
    url: row.users__country___link_overview_url ?? null,
  }));
}
