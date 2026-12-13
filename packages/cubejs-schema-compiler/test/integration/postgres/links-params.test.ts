import { PostgresQuery } from '../../../src/adapter';
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

describe('Link params', () => {
  jest.setTimeout(200000);

  const name = '100% C# & a=b+c ?/';

  const compilers = prepareYamlCompiler(`
cubes:
  - name: items
    sql: >
      SELECT 1 AS id, '${name}' AS name

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

      - name: search_url
        sql: "'https://example.com/search'"
        type: string

      - name: search_url_with_query
        sql: "'https://example.com/search?lang=en'"
        type: string

      - name: name
        sql: name
        type: string
        links:
          - name: search
            label: Search
            url: "{search_url}"
            params:
              - key: q
                value: "{name}"
              - key: id
                value: "{id}"
          - name: search_with_query
            label: Search with query
            url: "{search_url_with_query}"
            params:
              - key: q
                value: "{name}"
          - name: drill
            label: Drill
            dashboard: dash1
            params:
              - key: items.name
                value: "{name}"
  `);

  async function addresses() {
    await compilers.compile();
    const query = compilers.createQuery(PostgresQuery, {
      dimensions: [
        'items.name___link_search_url',
        'items.name___link_search_with_query_url',
        'items.name___link_drill_url',
      ],
      timezone: 'UTC',
      preAggregationsSchema: '',
    });
    const [row] = await dbRunner.testQuery(query.buildSqlAndParams());
    return row;
  }

  it('encodes each value so it decodes back unchanged', async () => {
    const row = await addresses();

    const search = new URL(row.items__name___link_search_url);
    expect(search.origin + search.pathname).toBe('https://example.com/search');
    expect([...search.searchParams]).toEqual([['q', name], ['id', '1']]);
    expect(search.hash).toBe('');

    const drill = new URL(row.items__name___link_drill_url, 'https://cube.example');
    expect(drill.pathname).toBe('/dashboard/dash1');
    expect([...drill.searchParams]).toEqual([['items.name', name]]);
    expect(drill.hash).toBe('');
  });

  it('appends params to a url that already has a query string', async () => {
    const row = await addresses();

    const search = new URL(row.items__name___link_search_with_query_url);
    expect(search.origin + search.pathname).toBe('https://example.com/search');
    expect([...search.searchParams]).toEqual([['lang', 'en'], ['q', name]]);
  });
});
