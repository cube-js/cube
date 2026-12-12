import { BigqueryQuery } from '../../src/adapter/BigqueryQuery';
import { prepareYamlCompiler } from './PrepareCompiler';

// BigQuery has no integration runner in this package, so this checks the generated SQL.
describe('Links with params on BigQuery', () => {
  it('builds the address with CONCAT and casts values to STRING', async () => {
    const compilers = prepareYamlCompiler(`
cubes:
  - name: users
    sql_table: users

    dimensions:
      - name: id
        sql: id
        type: number
        primary_key: true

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
`);
    await compilers.compile();

    const query = compilers.createQuery(BigqueryQuery, {
      dimensions: ['users.country___link_overview_url'],
    });
    const [sql] = query.buildSqlAndParams();

    expect(sql).toContain("CONCAT('/dashboard/country-overview', '?users_view.country=', REPLACE(");
    expect(sql).toContain('CAST(`users`.country as STRING)');
    expect(sql).toContain("'&id=', REPLACE(");
    expect(sql).toContain('CAST(`users`.id as STRING)');
    expect(sql).not.toContain('||');
    expect(sql).not.toContain('TEXT');
  });
});
