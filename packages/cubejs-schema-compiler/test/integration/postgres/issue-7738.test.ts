// https://github.com/cube-js/cube/issues/7738
//
// Querying `phone_calls` measures by `teams.name` goes through a many-to-many path
// (teams -> user_teams -> users -> phone_calls), so the measures are multiplied
// and Cube deduplicates them through a keys subquery. When a calculated measure
// (`interested_rate`) references `{total_count}` and one of its components reaches
// another cube (`phone_call_dispositions`):
//  - the legacy planner renders `{total_count}` without its aggregate inside the
//    measure subquery (`NULLIF(phone_call_id, 0)`), which is invalid SQL
//    (`operator does not exist: uuid = integer` / `cannot cast type uuid to numeric`);
//  - Tesseract refuses the query ("has no aggregate of its own, so it cannot be
//    re-aggregated ..."), even when every component is a proper `count` measure.
// Expected: correct results, as for the same query without the multiplying dimension.
import { prepareYamlCompiler } from '../../unit/PrepareCompiler';
import { dbRunner } from './PostgresDBRunner';

const schema = (connectedCount: string, interestedCount: string) => `
cubes:
  - name: users
    sql: >
      SELECT 1 AS user_key, 'u1@example.com' AS email
      UNION ALL
      SELECT 2 AS user_key, 'u2@example.com' AS email

    dimensions:
      - name: email
        sql: email
        type: string
      - name: user_key
        sql: user_key
        type: number
        primary_key: true

    joins:
      - name: phone_calls
        relationship: has_many
        sql: "{CUBE}.user_key = {phone_calls.user_key}"

  - name: user_teams
    sql: >
      SELECT 1 AS user_team_id, 1 AS user_key, 10 AS team_key
      UNION ALL
      SELECT 2 AS user_team_id, 2 AS user_key, 10 AS team_key

    joins:
      - name: users
        relationship: belongs_to
        sql: "{CUBE}.user_key = {users.user_key}"

    dimensions:
      - name: user_key
        sql: user_key
        type: number
      - name: team_key
        sql: team_key
        type: number
      - name: user_team_id
        sql: user_team_id
        type: number
        primary_key: true

  - name: teams
    sql: >
      SELECT 10 AS team_key, 'Team A' AS name

    joins:
      - name: user_teams
        relationship: has_many
        sql: "{CUBE}.team_key = {user_teams.team_key}"

    dimensions:
      - name: name
        sql: name
        type: string
      - name: team_key
        sql: team_key
        type: number
        primary_key: true

  - name: phone_calls
    sql: >
      SELECT '00000000-0000-0000-0000-000000000001'::uuid AS phone_call_id, 1 AS user_key, TRUE AS answered, FALSE AS machine, 'd1'::text AS phone_call_disposition_key
      UNION ALL
      SELECT '00000000-0000-0000-0000-000000000002'::uuid, 1, FALSE, FALSE, 'd2'::text
      UNION ALL
      SELECT '00000000-0000-0000-0000-000000000003'::uuid, 2, TRUE, FALSE, 'd1'::text
      UNION ALL
      SELECT '00000000-0000-0000-0000-000000000004'::uuid, 2, TRUE, TRUE, 'd2'::text

    measures:
      - name: total_count
        type: count
        sql: phone_call_id

${connectedCount}
      - name: connected_rate
        type: number
        sql: "ROUND({connected_count}::decimal / NULLIF({total_count}, 0) * 100, 2)"

${interestedCount}
      - name: interested_rate
        type: number
        sql: "ROUND({interested_count}::decimal / NULLIF({total_count}, 0) * 100, 2)"

    joins:
      - name: phone_call_dispositions
        relationship: belongs_to
        sql: "{CUBE}.phone_call_disposition_key = {phone_call_dispositions.phone_call_disposition_key}"

    dimensions:
      - name: phone_call_id
        sql: phone_call_id
        type: string
        primary_key: true
      - name: user_key
        sql: user_key
        type: number

  - name: phone_call_dispositions
    sql: >
      SELECT 'd1'::text AS phone_call_disposition_key, 'Interested' AS label
      UNION ALL
      SELECT 'd2'::text, 'Not interested'

    dimensions:
      - name: phone_call_disposition_key
        sql: phone_call_disposition_key
        type: string
        primary_key: true
      - name: label
        sql: label
        type: string
`;

const query = {
  dimensions: ['teams.name'],
  measures: [
    'phone_calls.total_count',
    'phone_calls.connected_rate',
    'phone_calls.interested_rate',
  ],
};

const expected = [{
  teams__name: 'Team A',
  phone_calls__total_count: '4',
  phone_calls__connected_rate: '50.00',
  phone_calls__interested_rate: '50.00',
}];

describe('Issue #7738: calculated measure over multiplied measures reaching another cube', () => {
  jest.setTimeout(200000);

  it('model from the issue (raw aggregates in number measures)', async () => {
    const compilers = prepareYamlCompiler(schema(
      `      - name: connected_count
        type: number
        sql: "COUNT(*) FILTER (WHERE {CUBE}.answered = TRUE AND {CUBE}.machine IS FALSE)"
`,
      `      - name: interested_count
        type: number
        sql: "COUNT(*) FILTER (WHERE {phone_call_dispositions.label} = 'Interested')::decimal"
`,
    ));
    await dbRunner.runQueryTest(query, expected, compilers);
  });

  it('idiomatic model (filtered count measures)', async () => {
    const compilers = prepareYamlCompiler(schema(
      `      - name: connected_count
        type: count
        filters:
          - sql: "{CUBE}.answered = TRUE AND {CUBE}.machine IS FALSE"
`,
      `      - name: interested_count
        type: count
        filters:
          - sql: "{phone_call_dispositions.label} = 'Interested'"
`,
    ));
    await dbRunner.runQueryTest(query, expected, compilers);
  });
});
