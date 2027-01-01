// eslint-disable-next-line import/no-extraneous-dependencies
import { afterAll, beforeAll, jest, expect, test } from '@jest/globals';
import { sign } from 'jsonwebtoken';
import { Client as PgClient } from 'pg';
import cubejs, { CubeApi, Query } from '@cubejs-client/core';
import { getEnv } from '@cubejs-backend/shared';
import { PostgresDBRunner } from '@cubejs-backend/testing-shared';
import type { StartedTestContainer } from 'testcontainers';

import { BirdBox, getBirdbox } from '../src';
import {
  DEFAULT_CONFIG,
  JEST_AFTER_ALL_DEFAULT_TIMEOUT,
  JEST_BEFORE_ALL_DEFAULT_TIMEOUT,
  stopIfStarted,
} from './smoke-tests';

const PG_PORT = 5656;
let connectionId = 0;

const DEFAULT_API_TOKEN = sign({
  auth: {
    username: 'nobody',
    userAttributes: {},
  },
}, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
  expiresIn: '2 days'
});

async function createPostgresClient(user: string, password: string) {
  connectionId++;
  const currentConnId = connectionId;

  console.debug(`[pg] new connection ${currentConnId}`);

  const conn = new PgClient({
    database: 'db',
    port: PG_PORT,
    host: '127.0.0.1',
    user,
    password,
    ssl: false,
  });
  conn.on('error', (err) => {
    console.log(err);
  });
  conn.on('end', () => {
    console.debug(`[pg] end ${currentConnId}`);
  });

  await conn.connect();

  return conn;
}

describe('Cube RBAC Engine', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    await PostgresDBRunner.loadEcom(db);
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'false',
        NODE_ENV: 'production',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${PG_PORT}`,
      },
      {
        schemaDir: 'rbac/model',
        cubejsConfig: 'rbac/cube.js',
      }
    );
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  describe('RBAC via SQL API', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('admin', 'admin_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT * from line_items', async () => {
      const res = await connection.query('SELECT * FROM line_items limit 10');
      // This query should return all rows because of the `allow_all` statement
      // It should also exclude the `created_at` dimension as per memberLevel policy
      expect(res.rows).toMatchSnapshot('line_items');
    });

    test('SELECT * from line_items_view_no_policy', async () => {
      const res = await connection.query('SELECT * FROM line_items_view_no_policy limit 10');
      // This should query the line_items cube through the view that should
      // allow for the ommitted `created_at` dimension to be included
      expect(res.rows).toMatchSnapshot('line_items_view_no_policy');
    });

    test('SELECT * from line_items_view_price_gt_200', async () => {
      const res = await connection.query('SELECT * FROM line_items_view_price_gt_200 limit 10');
      // This query should add an extra filter by `price_dim` defined at the view level
      expect(res.rows).toMatchSnapshot('line_items_view_price_gt_200');
    });

    test('view row-level filter applies to a view read only in a join condition', async () => {
      const res = await connection.query(
        `SELECT d.v FROM line_items_view_price_gt_200 l
         INNER JOIN (SELECT CASE WHEN price_dim > 0 THEN 1 ELSE 0 END AS v FROM line_items_view_price_gt_200 GROUP BY 1) d
         ON (CASE WHEN l.price_dim <= 200 THEN 1 END) = d.v`
      );
      expect(res.rows).toEqual([]);

      const allowed = await connection.query(
        `SELECT d.v FROM line_items_view_price_gt_200 l
         INNER JOIN (SELECT CASE WHEN price_dim > 0 THEN 1 ELSE 0 END AS v FROM line_items_view_price_gt_200 GROUP BY 1) d
         ON (CASE WHEN l.price_dim > 200 THEN 1 END) = d.v`
      );
      expect(allowed.rows.length).toBeGreaterThan(0);
    });

    test('SELECT * from orders', async () => {
      let failed = false;

      try {
        // Orders cube does not expose any members so, the query should fail
        await connection.query('SELECT * FROM orders');
      } catch (e) {
        failed = true;
      }
      expect(failed).toBe(true);

      const res = await connection.query('SELECT * FROM orders_open limit 10');
      // Open version of the orders cube should return everything
      expect(res.rows).toMatchSnapshot('orders_open');
    });

    test('SELECT * from orders_view', async () => {
      const res = await connection.query('SELECT * FROM orders_view limit 10');
      // Orders cube should be visible via the view
      expect(res.rows).toMatchSnapshot('orders_view');
    });

    test('SELECT * from line_items_view_joined_orders', async () => {
      const res = await connection.query('SELECT * FROM line_items_view_joined_orders limit 10');
      // Querying the line_items cube with joined orders should take into account
      // orders row level policy and return only a few rows with select ids
      expect(res.rows).toMatchSnapshot('orders_view');
    });

    test('row-level filters from cube AND view layers are both applied', async () => {
      // The underlying `orders` cube policy restricts rows to id IN {1, 10, 11}
      // (group "*" → id = 1, group admin → id = 10 OR id = 11). The view adds its
      // own row filter id < 11. Both layers must apply (AND), so the visible ids
      // are the intersection: {1, 10}.
      const res = await connection.query('SELECT id FROM orders_two_layer_test ORDER BY id');
      const ids = res.rows.map(row => Number(row.id)).sort((a, b) => a - b);
      expect(ids).toEqual([1, 10]);
    });

    test('a cursor reads the rows the access policies allow', async () => {
      // Tableau reads results through a cursor: FETCH runs the plan DECLARE built
      await connection.query('BEGIN');

      try {
        await connection.query('DECLARE "rbac_cursor" CURSOR FOR SELECT id FROM orders_two_layer_test ORDER BY id');
        const first = await connection.query('FETCH 1 IN "rbac_cursor"');
        const rest = await connection.query('FETCH 10 IN "rbac_cursor"');
        await connection.query('CLOSE "rbac_cursor"');
        const ids = [...first.rows, ...rest.rows].map(row => Number(row.id));
        expect(ids).toEqual([1, 10]);
      } finally {
        await connection.query('COMMIT');
      }
    });

    test('SELECT * from users', async () => {
      const res = await connection.query('SELECT * FROM users limit 10');
      // Querying a cube with nested filters and mixed values should not cause any issues
      expect(res.rows).toMatchSnapshot('users');
    });

    test('SELECT * from users_view', async () => {
      const res = await connection.query('SELECT * FROM users_view limit 10');
      // Make sure view policies are evaluated correctly in yaml schemas
      expect(res.rows).toMatchSnapshot('users_view_js');
    });
  });

  describe('RBAC via SQL API manager', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('manager', 'manager_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT * from line_items', async () => {
      const res = await connection.query('SELECT * FROM line_items limit 10');
      // This query should return rows allowed by the default policy
      // because the manager security context has a wrong city and should not match
      // two conditions defined on the manager policy
      expect(res.rows).toMatchSnapshot('line_items_manager');
    });
  });

  describe('RBAC via SQL API default policy', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('default', 'default_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT with member expressions', async () => {
      const res = await connection.query('SELECT COUNT(city) as count from "users" HAVING (COUNT(1) > 0)');
      // Pushed SQL queries should not fail
      expect(res.rows).toMatchSnapshot('users_member_expression');
    });
  });

  describe('RBAC via SQL changing users', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('restricted', 'restricted_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('Switching user should allow more members to be visible', async () => {
      const resDefault = await connection.query('SELECT * FROM line_items limit 10');
      expect(resDefault.rows).toMatchSnapshot('line_items_default');

      await connection.query('SET USER=admin');

      const resAdmin = await connection.query('SELECT * FROM line_items limit 10');
      expect(resAdmin.rows).toMatchSnapshot('line_items');
    });
  });

  /**
   * Test case for overlapping access policies with member-level and row-level filters.
   *
   * This tests the scenario where:
   * - Policy 1: group "*" with memberLevel.includes: [] (no members)
   * - Policy 2: group "developer" with memberLevel.includes: "*" and row_level filters
   *
   * The row-level filter from the developer policy SHOULD be applied when a developer
   * queries for members, because:
   *
   *   Members
   *     ^
   *     |   ┌─────────────────┐
   *     |   │    Policy 1     │  (no members, no row filter)
   *     |   │   ┌─────────────┼───────────────┐
   *     |   │   │             │               │
   *     |   └───┼─────────────┘   Policy 2    │  (all members, with row filter)
   *     |       │                             │
   *     |       └─────────────────────────────┘
   *     └──────────────────────────────────────────> Rows
   *
   * Policy 1 covers no members (empty includes), so it should not affect row filtering.
   * Policy 2 covers all members with a row filter, so the filter MUST be applied.
   */
  describe('RBAC via SQL API developer (overlapping policies)', () => {
    let connection: PgClient;
  
    beforeAll(async () => {
      connection = await createPostgresClient('developer', 'developer_password');
    });
  
    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);
  
    test('SELECT * from customers should apply row-level filter', async () => {
      const res = await connection.query('SELECT * FROM customers limit 10');
      // This query should return rows filtered by city (Los Angeles, New York) from Policy 2
      // even though Policy 1 (group "*") has empty member includes
      expect(res.rows).toMatchSnapshot('customers_developer');
      expect(res.rows.length).toBeGreaterThan(0);
    });
  
    test('SELECT count from customers should apply row-level filter', async () => {
      const res = await connection.query('SELECT count FROM customers');
      // Count should reflect the filtered rows
      expect(res.rows).toMatchSnapshot('customers_developer_count');
    });

    test('row-level filter applies to a cube read only in a join condition', async () => {
      const cities = '(SELECT city FROM customers GROUP BY 1)';
      const own = await connection.query(
        `SELECT d.city FROM customers c INNER JOIN ${cities} d ON c.city = d.city`
      );
      const count = await connection.query('SELECT MEASURE(count) AS count FROM customers');
      expect(own.rows.length).toBe(Number(count.rows[0].count));

      const other = await connection.query(
        `SELECT d.city FROM customers c INNER JOIN ${cities} d
         ON (CASE WHEN c.city IN ('Los Angeles', 'New York') THEN 'none' ELSE 'Los Angeles' END) = d.city`
      );
      expect(other.rows).toEqual([]);
    });
  });
  
  describe('RBAC via SQL API admin (overlapping policies - allowAll)', () => {
    let connection: PgClient;
  
    beforeAll(async () => {
      // Admin is in 'leadership' group which has allowAll
      connection = await createPostgresClient('admin', 'admin_password');
    });
  
    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);
  
    test('SELECT * from customers should not apply row-level filter for admin', async () => {
      const res = await connection.query('SELECT * FROM customers limit 10');
      // Admin should see all rows without any filter (allowAll)
      expect(res.rows).toMatchSnapshot('customers_admin');
    });
  });

  /**
   * Two-dimensional policy overlap test (matches diagram in CompilerApi.ts:559-647)
   *
   * Policy 1 (group "*"): covers members a, b, id with row filter R1 (id < 500)
   * Policy 2 (group "policy2_group"): covers members b, c, id with row filter R2 (id >= 500)
   *
   *   Members
   *     ^
   *     |       ┌─────────────────────────────┐
   *   c |       │          Policy 2           │
   *     |   ┌───┼─────────────┐               │
   *   b |   │   │  (overlap)  │               │
   *     |   │   └─────────────┼───────────────┘
   *   a |   │    Policy 1     │
   *     |   └─────────────────┘
   *     └──────────────────────────────────────────> Rows
   *              R1 (id<500)   R2 (id>=500)
   */
  describe('RBAC two-dimensional policy overlap (a,b,c diagram)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      // User is in group policy2_group, so both Policy 1 (*) and Policy 2 apply
      connection = await createPostgresClient('policy_test', 'policy_test_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    /**
     * Case 1: Query members (a, b)
     * Only Policy 1 covers ALL queried members → R1 rows visible (id < 500)
     */
    test('Case 1: Query (a, b) → Only R1 rows (id < 500)', async () => {
      const res = await connection.query(
        'SELECT member_a, member_b FROM policy_overlap_test LIMIT 1000'
      );
      // R1 filter: id < 500, so count should be exactly 499
      expect(res.rows.length).toBe(499);
    });

    /**
     * Case 2: Query members (b, c)
     * Only Policy 2 covers ALL queried members → R2 rows visible (id >= 500)
     */
    test('Case 2: Query (b, c) → Only R2 rows (id >= 500)', async () => {
      const res = await connection.query(
        'SELECT member_b, member_c FROM policy_overlap_test LIMIT 60000'
      );
      // R2 filter: id >= 500, should get rows from the upper range
      // The exact count depends on total rows in line_items table
      expect(res.rows.length).toBeGreaterThan(0);
    });

    /**
     * Case 3: Query member (b) only
     * Both policies cover member b → Union of R1 ∪ R2 rows visible (all rows)
     */
    test('Case 3: Query (b) only → R1 ∪ R2 rows (union, all rows)', async () => {
      // First get count from R1 only (querying a, b)
      const r1Res = await connection.query(
        'SELECT member_a, member_b FROM policy_overlap_test LIMIT 1000'
      );
      const r1Count = r1Res.rows.length;

      // Now get count from union (querying just b - both policies apply)
      const unionRes = await connection.query(
        'SELECT member_b FROM policy_overlap_test LIMIT 60000'
      );
      const unionCount = unionRes.rows.length;

      // Union should return more rows than R1 alone
      expect(unionCount).toBeGreaterThan(r1Count);
    });

    /**
     * Case 4: Query members (a, b, c)
     * Neither policy covers ALL three → NO rows visible (denied)
     */
    test('Case 4: Query (a, b, c) → Access denied (empty result)', async () => {
      const res = await connection.query(
        'SELECT member_a, member_b, member_c FROM policy_overlap_test LIMIT 10'
      );
      // No policy covers all three members, so access is denied
      expect(res.rows.length).toBe(0);
    });
  });

  /**
   * Multi-group member-level access union (CUB-2758).
   *
   * multi_group_test view has two access policies, each matched by a different
   * group, granting DIFFERENT members and WITHOUT any row_level filter (so row
   * access defaults to allow-all):
   *   - group mg_group_a → member_a
   *   - group mg_group_c → member_c
   *
   * multi_group_user belongs to BOTH groups. Because neither policy has a
   * row-level filter, member-level access must be the UNION across the matching
   * policies: querying member_a together with member_c must return data.
   */
  describe('RBAC multi-group member-level access union (no row filters)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('multi_group_user', 'multi_group_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('single-policy member is accessible (member_a)', async () => {
      const res = await connection.query(
        'SELECT member_a FROM multi_group_test LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);
    });

    test('single-policy member is accessible (member_c)', async () => {
      const res = await connection.query(
        'SELECT member_c FROM multi_group_test LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);
    });

    test('union of member access across groups returns data (member_a + member_c)', async () => {
      const res = await connection.query(
        'SELECT member_a, member_c FROM multi_group_test LIMIT 10'
      );
      // Both policies are allow-all (no row_level filter), so the member-level
      // access is the union: the cross-group query must return rows.
      expect(res.rows.length).toBeGreaterThan(0);
    });
  });

  // https://github.com/cube-js/cube/issues/11769
  describe('RBAC member-level denial via REST API', () => {
    const token = sign({
      auth: {
        username: 'mg_group_a_only',
        userAttributes: {},
        groups: ['mg_group_a'],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    test('a member denied by member_level is a client error, not a 500 suggesting `public: true`', async () => {
      const response = await fetch(`${birdbox.configuration.apiUrl}/load`, {
        method: 'POST',
        headers: { Authorization: token, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          query: {
            measures: ['multi_group_test.count'],
            dimensions: ['multi_group_test.member_c'],
          },
        }),
      });
      const body = await response.json() as { error?: string };

      expect(response.status).toBeGreaterThanOrEqual(400);
      expect(response.status).toBeLessThan(500);
      expect(body.error).not.toContain('public: true');
    });
  });

  /**
   * Data masking tests via member_masking access policies.
   *
   * masking_test cube has dimensions and measures with mask definitions:
   *   - secret_string: mask with SQL expression CONCAT('***', RIGHT(..., 2))
   *   - secret_number: mask with static -1
   *   - secret_boolean: mask with FALSE
   *   - count measure: mask with 12345
   *   - count_d measure: mask with 34567
   *
   * Three user profiles:
   *   - masking_viewer: group "*" only → all members masked (memberLevel includes=[])
   *   - masking_full: has masking_full_access group → full access to all members
   *   - masking_partial: has masking_partial group → id, public_dim, total_quantity unmasked; rest masked
   */
  describe('RBAC data masking via SQL API (masking_viewer)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('masking_viewer', 'masking_viewer_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT * from masking_test returns masked values', async () => {
      const res = await connection.query(
        'SELECT * FROM masking_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.secret_number).toBe(-1);
        expect(row.secret_boolean).toBe(false);
        expect(row.public_dim).toBeNull();
        expect(Number(row.count)).toBe(12345);
        expect(Number(row.count_d)).toBe(34567);
        expect(row.secret_string).toMatch(/^\*\*\*.{1,2}$/);
      }
    });
  });

  describe('RBAC data masking via SQL API (masking_full)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('masking_full', 'masking_full_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT from masking_test returns real values', async () => {
      const res = await connection.query(
        'SELECT * FROM masking_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // Full access user should see actual values, not masks
        expect(row.secret_number).not.toBe(-1);
        expect(Number(row.count)).not.toBe(12345);
      }
    });
  });

  describe('RBAC data masking via SQL API (masking_partial)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('masking_partial', 'masking_partial_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT mix of unmasked and masked members', async () => {
      const res = await connection.query(
        'SELECT * FROM masking_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.public_dim).not.toBeNull();
        expect(row.total_quantity).not.toBeNull();
        expect(row.secret_number).toBe(-1);
        expect(Number(row.count)).toBe(12345);
      }
    });

    test('masked member read only in a join condition stays masked', async () => {
      // The sub-query yields the mask itself, so the join matches only while the outer read is masked too
      const res = await connection.query(
        `SELECT m.public_dim, d.v FROM masking_test m
         INNER JOIN (SELECT secret_number AS v FROM masking_test GROUP BY 1) d ON m.secret_number = d.v`
      );
      const all = await connection.query('SELECT public_dim FROM masking_test');
      expect(res.rows.length).toBeGreaterThan(0);
      expect(res.rows.length).toBe(all.rows.length);

      const real = await connection.query(
        `SELECT m.public_dim, d.v FROM masking_test m
         INNER JOIN (SELECT secret_number AS v FROM masking_test GROUP BY 1) d
         ON (CASE WHEN m.secret_number <> -1 THEN -1 END) = d.v`
      );
      expect(real.rows).toEqual([]);
    });

    test('masked MEASURE() grouped by real dimension', async () => {
      const res = await connection.query(
        'SELECT public_dim, MEASURE("masking_test"."count") AS "count" FROM masking_test GROUP BY 1 ORDER BY 1 LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.public_dim).not.toBeNull();
        expect(Number(row.count)).toBe(12345);
      }
    });

    test('masked MEASURE() grouped by masked dimension', async () => {
      const res = await connection.query(
        'SELECT secret_number, MEASURE("masking_test"."count") AS "count" FROM masking_test GROUP BY 1 LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.secret_number).toBe(-1);
        expect(Number(row.count)).toBe(12345);
      }
    });
  });

  /**
   * Conditional masking: when a policy grants full member_level access WITH
   * row_level filters, the masking is conditional on the row filter.
   * Rows matching the filter see unmasked values; other rows see masked values.
   *
   * conditional_masking_test cube:
   *   - group "*": member_level includes=[], member_masking includes="*"
   *   - group "conditional_mask_group": member_level includes="*", row_level filter product_id <= 3
   *
   * For conditional_mask_user (group: conditional_mask_group):
   *   - product_id dimension: rows with product_id <= 3 show real value, others show masked (-1 for price)
   */
  describe('RBAC conditional masking with row-level filters via SQL API', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('conditional_mask_user', 'conditional_mask_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('conditional_masking_test returns CASE WHEN masked values based on row filter', async () => {
      const res = await connection.query(
        'SELECT product_id, price FROM conditional_masking_test ORDER BY product_id LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        if (Number(row.product_id) <= 3) {
          // Rows matching the row filter should have real (unmasked) price
          expect(Number(row.price)).not.toBe(-1);
        } else {
          // Rows NOT matching the row filter should have masked price (-1)
          expect(Number(row.price)).toBe(-1);
        }
      }
    });

    // Smoke test: only one filter policy matches (conditional_mask_group). For an
    // aggregate measure (total_price), a per-row CASE WHEN over the row filter would
    // reference product_id at row grain while the measure is aggregated. Since
    // product_id is not in the GROUP BY, the conditional CASE must NOT be triggered —
    // the measure renders the mask value (NULL) and the query compiles successfully.
    test('aggregate measure: single filter policy does not trigger CASE when filter member is not in the group by', async () => {
      const res = await connection.query(
        'SELECT price, MEASURE("conditional_masking_test"."total_price") AS total_price FROM conditional_masking_test GROUP BY 1 ORDER BY 1 LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // product_id (the row filter member) is not in the GROUP BY, so total_price
        // is masked (NULL) rather than rendered as an invalid CASE WHEN over the
        // aggregate.
        expect(row.total_price).toBeNull();
      }
    });

    // Smoke test: when the query itself is already at least as restrictive as the
    // conditional mask's row filter (here `product_id <= 3`, identical to the
    // policy filter), every returned row satisfies the filter, so the conditional
    // mask is unnecessary. The member is unmasked — and the aggregate measure
    // renders its real value instead of being masked to NULL.
    test('query filter equal to the row-security filter unmasks the aggregate measure', async () => {
      const res = await connection.query(
        'SELECT MEASURE("conditional_masking_test"."total_price") AS total_price FROM conditional_masking_test WHERE product_id <= 3'
      );
      expect(res.rows.length).toBe(1);
      // Unmasked: the query is already scoped to the mask filter's rows.
      expect(res.rows[0].total_price).not.toBeNull();
      expect(Number(res.rows[0].total_price)).toBeGreaterThan(0);
    });

    // Conversely, a more restrictive query filter (a subset of the mask filter's
    // rows) also unmasks the dimension — no CASE WHEN, just real values.
    test('query filter more restrictive than the row-security filter unmasks the dimension', async () => {
      const res = await connection.query(
        'SELECT product_id, price FROM conditional_masking_test WHERE product_id <= 2 ORDER BY product_id LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // All rows are within product_id <= 2 ⊆ product_id <= 3, so price is real.
        expect(Number(row.price)).not.toBe(-1);
      }
    });

    // Negative case (soundness): a query filter that is NOT at least as
    // restrictive as the mask filter (product_id <= 10 is broader than the
    // mask's product_id <= 3) must NOT unmask. The conditionally-masked
    // aggregate measure stays masked (NULL) because product_id is not in the
    // GROUP BY — the optimization only applies when the query is provably at
    // least as restrictive as the row-security filter.
    test('query filter less restrictive than the row-security filter does not unmask the measure', async () => {
      const res = await connection.query(
        'SELECT MEASURE("conditional_masking_test"."total_price") AS total_price FROM conditional_masking_test WHERE product_id <= 10'
      );
      // Not unmasked: product_id <= 10 is broader than the mask filter
      // product_id <= 3, so the measure stays masked (NULL) for every row.
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.total_price).toBeNull();
      }
    });
  });

  // A date query filter lifts the mask only when it is the policy's filter value for
  // value: narrower and equivalent ranges are not proven to sit inside the policy range.
  describe('RBAC conditional masking with date row filters via REST API', () => {
    const CUBE = 'conditional_date_masking_test';
    const POLICY_RANGE = ['2018-02-01', '2018-03-31'];

    const tokenFor = (group: string) => sign({
      auth: {
        username: group,
        userAttributes: {},
        groups: [group],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    let inRangeClient: CubeApi;
    let notInRangeClient: CubeApi;

    beforeAll(async () => {
      inRangeClient = cubejs(async () => tokenFor('conditional_date_mask_group'), {
        apiUrl: birdbox.configuration.apiUrl,
      });
      notInRangeClient = cubejs(async () => tokenFor('conditional_not_in_date_mask_group'), {
        apiUrl: birdbox.configuration.apiUrl,
      });
    });

    // A masked measure renders as a bare NULL, so the query stops aggregating
    // and returns a NULL per source row instead of a single row.
    const measureValues = async (client: CubeApi, measure: string, query: Partial<Query>) => {
      const result = await client.load({ measures: [`${CUBE}.${measure}`], ...query } as Query);

      return result.rawData().map((row) => row[`${CUBE}.${measure}`]);
    };

    const expectMasked = (values: unknown[]) => {
      expect(values.filter((value) => value !== null)).toEqual([]);
    };

    const dateFilter = (operator: string, values: string[]) => ({
      filters: [{ member: `${CUBE}.created_at`, operator, values }],
    } as Partial<Query>);

    test('rows are masked by date when the query has no filter', async () => {
      const result = await inRangeClient.load({
        dimensions: [`${CUBE}.created_at`, `${CUBE}.price`],
        limit: 5000,
      });
      const rows = result.rawData();
      const visible = rows.filter((row) => row[`${CUBE}.created_at`] !== null);
      const masked = rows.filter((row) => row[`${CUBE}.created_at`] === null);
      expect(visible.length).toBeGreaterThan(0);
      // Every row outside the range collapses into the same masked values.
      expect(masked).toEqual([{ [`${CUBE}.created_at`]: null, [`${CUBE}.price`]: '-1' }]);

      for (const row of visible) {
        const createdAt = String(row[`${CUBE}.created_at`]);
        expect(createdAt >= '2018-02-01' && createdAt < '2018-04-01').toBe(true);
        expect(Number(row[`${CUBE}.price`])).not.toBe(-1);
      }
    });

    test('the policy date range as a query filter unmasks the measure', async () => {
      const values = await measureValues(inRangeClient, 'total_price', dateFilter('inDateRange', POLICY_RANGE));
      expect(values).toEqual(['4344']);
    });

    const unprovenFilters: [string, string, string[]][] = [
      ['a narrower range', 'inDateRange', ['2018-02-10', '2018-02-20']],
      ['a wider range', 'inDateRange', ['2018-01-01', '2018-12-31']],
      ['the same range as timestamps', 'inDateRange', ['2018-02-01T00:00:00.000', '2018-03-31T23:59:59.999']],
      ['the complement of the range', 'notInDateRange', POLICY_RANGE],
      ['only the lower bound', 'afterOrOnDate', ['2018-02-01']],
    ];

    unprovenFilters.forEach(([name, operator, values]) => {
      test(`${name} keeps the measure masked`, async () => {
        expectMasked(await measureValues(inRangeClient, 'total_price', dateFilter(operator, values)));
      });
    });

    test('a date range in timeDimensions keeps the measure masked', async () => {
      const values = await measureValues(inRangeClient, 'total_price', {
        timeDimensions: [{ dimension: `${CUBE}.created_at`, dateRange: POLICY_RANGE as [string, string] }],
      });
      expect(values.length).toBeGreaterThan(0);
      expectMasked(values);
    });

    test('the policy notInDateRange as a query filter unmasks the measure', async () => {
      const values = await measureValues(notInRangeClient, 'count', dateFilter('notInDateRange', POLICY_RANGE));
      expect(values).toEqual(['474']);
    });

    // Reversed, the range excludes nothing: every row passes the query filter,
    // including the ones the policy masks.
    test('notInDateRange with reversed endpoints keeps the measures masked', async () => {
      const reversed = [POLICY_RANGE[1], POLICY_RANGE[0]];

      for (const measure of ['count', 'total_price']) {
        const values = await measureValues(notInRangeClient, measure, dateFilter('notInDateRange', reversed));
        expect(values.length).toBeGreaterThan(0);
        expectMasked(values);
      }
    });

    // Pins a data model error, not a mask Cube should keep: as text, '102' sorts below
    // the policy bound '20' and above the query bound '1000', so the row comes back unmasked.
    test('a narrower bound on a number dimension over a text column unmasks rows in text order', async () => {
      const client = cubejs(async () => tokenFor('conditional_text_number_mask_group'), {
        apiUrl: birdbox.configuration.apiUrl,
      });
      const prices = async (filters: Query['filters']) => {
        const result = await client.load({ dimensions: [`${CUBE}.price_text`], filters, limit: 5000 });

        return result.rawData().map((row) => row[`${CUBE}.price_text`]);
      };

      const unfiltered = await prices([]);
      expect(unfiltered).toContain(null);
      expect(unfiltered).not.toContain('102');

      const narrower = await prices([{ member: `${CUBE}.price_text`, operator: 'gt', values: ['1000'] }]);
      expect(narrower).toContain('102');
      expect(narrower).not.toContain(null);
    });

    // The shift moves the date filter with it, so the measure sums January and
    // February rows: the query filter doesn't keep it inside the policy.
    test('a time-shifted measure stays masked under the policy date range', async () => {
      const values = await measureValues(inRangeClient, 'total_price_prev_month', dateFilter('inDateRange', POLICY_RANGE));
      expect(values.length).toBeGreaterThan(0);
      expectMasked(values);
    });

    // exclude / keepOnly drop the date filter from the inner stage, so the
    // measure sums every row: the query filter doesn't keep it inside the policy.
    ['total_price_all_time', 'total_price_keep_only_id'].forEach((measure) => {
      test(`${measure} drops the query filter and stays masked under the policy date range`, async () => {
        const values = await measureValues(inRangeClient, measure, dateFilter('inDateRange', POLICY_RANGE));
        expect(values.length).toBeGreaterThan(0);
        expectMasked(values);
      });
    });
  });

  describe('RBAC conditional masking with numeric row filters via REST API', () => {
    const CUBE = 'conditional_numeric_masking_test';
    const clientFor = (group: string) => cubejs(async () => sign({
      auth: { username: group, userAttributes: {}, groups: [`conditional_numeric_${group}`] },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, { expiresIn: '2 days' }), {
      apiUrl: birdbox.configuration.apiUrl,
    });

    test.each<[
      string, 'gt' | 'gte' | 'lt' | 'lte', string, string[][], (string | null)[],
    ]>([
      ['lower', 'gte', '1.00000001', [['2', '-1'], ['3', '30']], [null, null]],
      ['upper', 'lte', '0.99999999', [['1', '10'], ['2', '-1']], [null, null]],
      ['lower', 'gt', '1.00000001', [['3', '30']], ['30']],
      ['upper', 'lt', '0.99999999', [['1', '10']], ['10']],
    ])('%s policy with %s %s respects the rounded real bound', async (group, operator, bound, expectedRows, expectedTotal) => {
      const client = clientFor(group);
      const filters = [{ member: `${CUBE}.amount`, operator, values: [bound] }];
      const result = await client.load({
        dimensions: [`${CUBE}.id`, `${CUBE}.secret`],
        filters,
        order: { [`${CUBE}.id`]: 'asc' },
      });

      expect(result.rawData().map(row => [row[`${CUBE}.id`], row[`${CUBE}.secret`]])).toEqual(expectedRows);

      const aggregate = await client.load({ measures: [`${CUBE}.total`], filters });
      expect(aggregate.rawData().map(row => row[`${CUBE}.total`])).toEqual(expectedTotal);
    });

    test('a numerically tighter bound on a string dimension keeps the mask', async () => {
      const client = clientFor('string');
      const result = await client.load({
        dimensions: [`${CUBE}.id`, `${CUBE}.secret`],
        filters: [{ member: `${CUBE}.code`, operator: 'gt', values: ['1000'] }],
        order: { [`${CUBE}.id`]: 'asc' },
      });

      expect(result.rawData().map(row => [row[`${CUBE}.id`], row[`${CUBE}.secret`]]))
        .toEqual([['2', '-1'], ['3', '30']]);

      const aggregate = await client.load({
        measures: [`${CUBE}.total`],
        filters: [{ member: `${CUBE}.code`, operator: 'gt', values: ['1000'] }],
      });
      expect(aggregate.rawData().map(row => row[`${CUBE}.total`])).toEqual([null, null]);
    });

    test('an identical bound on a string dimension unmasks the aggregate', async () => {
      const result = await clientFor('string').load({
        measures: [`${CUBE}.total`],
        filters: [{ member: `${CUBE}.code`, operator: 'gt', values: ['20'] }],
      });

      expect(result.rawData().map(row => row[`${CUBE}.total`])).toEqual(['30']);
    });
  });

  /**
   * Multiple conditional policies use OR across policies:
   *   - group "conditional_mask_group": product_id <= 3
   *   - group "conditional_mask_group_extra": product_id = 5
   *
   * For conditional_mask_multi_user (both groups):
   *   Unmasked when product_id <= 3 OR product_id = 5, masked otherwise.
   */
  describe('RBAC conditional masking with multiple policies (OR across policies)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('conditional_mask_multi_user', 'conditional_mask_multi_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('unmasked when any policy filter matches (OR across policies)', async () => {
      const res = await connection.query(
        'SELECT product_id, price FROM conditional_masking_test ORDER BY product_id LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        const pid = Number(row.product_id);
        if (pid <= 3 || pid === 5) {
          // Matches either policy filter → unmasked
          expect(Number(row.price)).not.toBe(-1);
        } else {
          // Matches neither policy filter → masked
          expect(Number(row.price)).toBe(-1);
        }
      }
    });

    // Smoke test: two filter policies match, so conditional masking is engaged and a
    // CASE WHEN would normally be triggered (the OR of both row filters). But for an
    // aggregate measure (total_price), the row filter members (product_id) are not in
    // the GROUP BY, so a per-row CASE WHEN over the aggregate would be invalid SQL.
    // The measure must render the mask (NULL) instead of the measure, and the query
    // must compile successfully.
    test('aggregate measure: multiple policies render mask instead of measure when row filter members are not in the group by', async () => {
      const res = await connection.query(
        'SELECT price, MEASURE("conditional_masking_test"."total_price") AS total_price FROM conditional_masking_test GROUP BY 1 ORDER BY 1 LIMIT 10'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.total_price).toBeNull();
      }
    });
  });

  /**
   * Single matching policy granting full (unmasked) access to a measure.
   *
   * single_policy_measure_test cube has two policies:
   *   - spm_mask_group  → masks all members (member_masking)
   *   - spm_full_group  → full member access + row filter product_id <= 3
   *
   * single_policy_measure_user belongs ONLY to spm_full_group, so only the
   * full-access policy matches. Because no matching policy masks the measure,
   * the masked measure must render its REAL aggregated value (not the mask),
   * and the row-level filter must still be applied — even for a measure-only
   * query with NO GROUP BY.
   */
  describe('RBAC single matching policy: unmasked measure with row filter (no group by)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('single_policy_measure_user', 'single_policy_measure_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('measure renders unmasked and row filter is applied with no group by', async () => {
      const res = await connection.query(
        'SELECT MEASURE("single_policy_measure_test"."total_quantity") AS total_quantity, ' +
        'MEASURE("single_policy_measure_test"."max_product_id") AS max_product_id ' +
        'FROM single_policy_measure_test'
      );
      // Measure-only query with no GROUP BY returns a single aggregated row.
      expect(res.rows.length).toBe(1);
      const row = res.rows[0];
      // Only the full-access policy matches (the masking policy targets a group
      // the user is not in), so the measure renders its real aggregated value,
      // not the mask (-1).
      expect(Number(row.total_quantity)).toBeGreaterThan(0);
      expect(Number(row.total_quantity)).not.toBe(-1);
      // The full-access policy's row-level filter (product_id <= 3) is applied.
      expect(Number(row.max_product_id)).toBeLessThanOrEqual(3);
    });
  });

  /**
   * View masking tests — masking follows the RLS pattern and is applied at
   * both cube and view levels. If a cube masks a member, it stays masked
   * even when accessed through a view that grants full access.
   *
   * Views:
   *   masking_view                  — full access at view level, but underlying cube masks for "*"
   *   masking_view_masked           — all members masked for "*"; full access for masking_full_access
   *   masking_view_partial          — public_dim + total_quantity unmasked; rest masked for "*"
   *   masking_view_over_hidden_cube — view over a cube where all members are hidden;
   *                                   view adds masking so members become accessible through it
   */
  describe('RBAC data masking via SQL API — views (masking_viewer)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('masking_viewer', 'masking_viewer_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('masking_view_masked returns masked values for default group', async () => {
      const res = await connection.query('SELECT * FROM masking_view_masked LIMIT 5');
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.secret_number).toBe(-1);
        expect(row.public_dim).toBeNull();
        expect(Number(row.count)).toBe(12345);
        expect(Number(row.count_d)).toBe(34567);
      }
    });

    test('masking_view_over_hidden_cube returns masked values for default group', async () => {
      const res = await connection.query('SELECT * FROM masking_view_over_hidden_cube LIMIT 5');
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.public_dim).not.toBeNull();
        expect(row.total_quantity).not.toBeNull();
        expect(row.secret_number).toBe(-1);
        expect(Number(row.count)).toBe(12345);
      }
    });
  });

  describe('RBAC data masking via SQL API — views (masking_full)', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('masking_full', 'masking_full_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('masking_view_masked returns real values for masking_full_access group', async () => {
      const res = await connection.query('SELECT * FROM masking_view_masked LIMIT 5');
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.secret_number).not.toBe(-1);
        expect(Number(row.count)).not.toBe(12345);
      }
    });

    test('masking_view_over_hidden_cube returns real values for masking_full_access group', async () => {
      // The underlying cube hides all members, but masking_full_access group
      // gets full access through the view's own policy.
      const res = await connection.query('SELECT * FROM masking_view_over_hidden_cube LIMIT 5');
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.secret_number).not.toBe(-1);
        expect(Number(row.count)).not.toBe(12345);
      }
    });
  });

  describe('RBAC data masking via REST API', () => {
    let maskingViewerClient: CubeApi;
    let maskingFullClient: CubeApi;
    let maskingPartialClient: CubeApi;

    const MASKING_VIEWER_TOKEN = sign({
      auth: {
        username: 'masking_viewer',
        userAttributes: {},
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    const MASKING_FULL_TOKEN = sign({
      auth: {
        username: 'masking_full',
        userAttributes: {},
        groups: ['masking_full_access'],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    const MASKING_PARTIAL_TOKEN = sign({
      auth: {
        username: 'masking_partial',
        userAttributes: {},
        groups: ['masking_partial'],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    beforeAll(async () => {
      maskingViewerClient = cubejs(async () => MASKING_VIEWER_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
      maskingFullClient = cubejs(async () => MASKING_FULL_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
      maskingPartialClient = cubejs(async () => MASKING_PARTIAL_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
    });

    test('cube: masking_viewer sees masked values', async () => {
      const result = await maskingViewerClient.load({
        measures: ['masking_test.count'],
        dimensions: ['masking_test.secret_number'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.secret_number']).toBe('-1');
        expect(row['masking_test.count']).toBe('12345');
      }
    });

    test('cube: masking_full sees real values', async () => {
      const result = await maskingFullClient.load({
        measures: ['masking_test.count'],
        dimensions: ['masking_test.public_dim'],
        order: { 'masking_test.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.count']).not.toBe('12345');
      }
    });

    test('cube: masking_partial sees mixed values', async () => {
      const result = await maskingPartialClient.load({
        measures: ['masking_test.total_quantity', 'masking_test.count'],
        dimensions: ['masking_test.public_dim'],
        order: { 'masking_test.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.total_quantity']).not.toBeNull();
        expect(row['masking_test.count']).toBe('12345');
        expect(row['masking_test.public_dim']).not.toBeNull();
      }
    });

    test('cube: masked measure grouped by masked dimension', async () => {
      const result = await maskingViewerClient.load({
        measures: ['masking_test.count'],
        dimensions: ['masking_test.secret_number'],
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.secret_number']).toBe('-1');
        expect(row['masking_test.count']).toBe('12345');
      }
    });

    test('cube: masked measure grouped by real dimension (partial access)', async () => {
      const result = await maskingPartialClient.load({
        measures: ['masking_test.count'],
        dimensions: ['masking_test.public_dim'],
        order: { 'masking_test.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.public_dim']).not.toBeNull();
        expect(row['masking_test.count']).toBe('12345');
      }
    });

    test('cube: multiple masked measures grouped by real dimension', async () => {
      const result = await maskingPartialClient.load({
        measures: ['masking_test.count', 'masking_test.total_quantity'],
        dimensions: ['masking_test.public_dim'],
        order: { 'masking_test.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_test.public_dim']).not.toBeNull();
        // count is masked, total_quantity is real
        expect(row['masking_test.count']).toBe('12345');
        expect(row['masking_test.total_quantity']).not.toBeNull();
      }
    });

    test('view: masking_view_masked — viewer sees masked values', async () => {
      const result = await maskingViewerClient.load({
        measures: ['masking_view_masked.count'],
        dimensions: ['masking_view_masked.secret_number'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_view_masked.secret_number']).toBe('-1');
        expect(row['masking_view_masked.count']).toBe('12345');
      }
    });

    test('view: masking_view_masked — full access sees real values', async () => {
      const result = await maskingFullClient.load({
        measures: ['masking_view_masked.count'],
        dimensions: ['masking_view_masked.public_dim'],
        order: { 'masking_view_masked.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_view_masked.count']).not.toBe('12345');
      }
    });

    test('view: masking_view — cube masking still applied through view', async () => {
      // masking_view grants full access at view level, but the underlying
      // cube masks all members for group "*". Masking follows RLS pattern.
      const result = await maskingViewerClient.load({
        measures: ['masking_view.count'],
        dimensions: ['masking_view.secret_number'],
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_view.secret_number']).toBe('-1');
        expect(row['masking_view.count']).toBe('12345');
      }
    });

    test('view over hidden cube: viewer sees masked values', async () => {
      // Underlying cube hides all members. View re-exposes them with masking.
      const result = await maskingViewerClient.load({
        measures: ['masking_view_over_hidden_cube.total_quantity', 'masking_view_over_hidden_cube.count'],
        dimensions: ['masking_view_over_hidden_cube.public_dim'],
        order: { 'masking_view_over_hidden_cube.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        // public_dim, total_quantity in view memberLevel → real values
        expect(row['masking_view_over_hidden_cube.total_quantity']).not.toBeNull();
        expect(row['masking_view_over_hidden_cube.public_dim']).not.toBeNull();
        // count not in view memberLevel → masked
        expect(row['masking_view_over_hidden_cube.count']).toBe('12345');
      }
    });

    test('view over hidden cube: full access sees real values', async () => {
      const result = await maskingFullClient.load({
        measures: ['masking_view_over_hidden_cube.count'],
        dimensions: ['masking_view_over_hidden_cube.public_dim'],
        order: { 'masking_view_over_hidden_cube.public_dim': 'asc' },
        limit: 5,
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['masking_view_over_hidden_cube.count']).not.toBe('12345');
      }
    });
  });

  describe('SECURITY_CONTEXT.cubeCloud features via SQL API', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('sc_test', 'sc_test_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('filter with scalar value generates equality (tenantId)', async () => {
      const res = await connection.query(
        'SELECT * FROM security_context_test'
      );
      expect(res.rows.length).toBe(1);
    });

    test('filter with array value generates IN clause (groups)', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_array_filter_test'
      );
      expect(res.rows.length).toBeGreaterThan(0);
    });

    test('toString interpolation renders as param in SQL', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_interpolation_test'
      );
      expect(res.rows.length).toBeGreaterThan(0);
    });

    test('groups shorthand in access policy row filter', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_groups_shorthand_test'
      );
      expect(res.rows.length).toBeGreaterThan(0);
    });

    test('userAttributes shorthand in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_ua_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // mask.sql is CAST(${userAttributes.tenantId} AS INTEGER)
        // sc_test user has tenantId = '1', so masked_price should be 1
        expect(row.masked_price).toBe(1);
      }
    });

    test('CUBE context in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_cube_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // mask.sql is ${CUBE}.product_id * -1, so masked_product should be negative
        expect(row.masked_product).toBeLessThan(0);
      }
    });

    test('userAttributes shorthand in YAML mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM yaml_ua_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // sc_test user has tenantId = '1', so the CASE WHEN evaluates to true
        // and masked_status should be the actual product_id (positive)
        expect(row.masked_status).toBeGreaterThan(0);
      }
    });

    test('joined cube reference in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_joined_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // mask.sql is ${orders.id} which joins orders and returns orders.id
        // The join should be resolved and masked_order_id should be a positive integer
        expect(row.masked_order_id).toBeGreaterThan(0);
      }
    });

    // The following tests reproduce the reported scenario where a view
    // re-exposes cube members whose mask.sql contains cross-cube / CUBE
    // references. The view uses prefix: true so mask.sql must compile
    // against the owning cube, not the view, and must not trigger the
    // "references foreign cubes" validation.
    test('view: mask.sql cross-cube refs resolve through prefixed view', async () => {
      const res = await connection.query(
        `SELECT
           view_mask_base_pid_full,
           view_mask_base_pid_cube_ref,
           view_mask_base_pid_cube_col,
           view_mask_base_pid_cube_name,
           view_mask_base_count
         FROM view_mask_test LIMIT 5`
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        // sc_test groups=['1','2'] doesn't include 'sensitive_data_access',
        // mask evaluates to -1 for all masked_* columns.
        expect(row.view_mask_base_pid_full).toBe(-1);
        expect(row.view_mask_base_pid_cube_ref).toBe(-1);
        expect(row.view_mask_base_pid_cube_col).toBe(-1);
        expect(row.view_mask_base_pid_cube_name).toBe(-1);
      }
    });
  });

  describe('SECURITY_CONTEXT.cubeCloud features via REST API', () => {
    let scClient: CubeApi;

    const SC_TEST_TOKEN = sign({
      cubeCloud: {
        userAttributes: {
          tenantId: '1',
        },
        groups: ['1', '2'],
      },
      auth: {
        username: 'sc_test',
        userAttributes: {},
        groups: [],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    beforeAll(async () => {
      scClient = cubejs(async () => SC_TEST_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
    });

    test('filter with scalar value (tenantId) via REST', async () => {
      const result = await scClient.load({
        measures: ['security_context_test.count'],
      });
      const rows = result.rawData();
      expect(rows.length).toBe(1);
      expect(rows[0]['security_context_test.count']).toBeDefined();
    });

    test('filter with array value (groups) generates IN clause via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_array_filter_test.count'],
      });
      const rows = result.rawData();
      expect(rows.length).toBe(1);
      expect(rows[0]['sc_array_filter_test.count']).toBeDefined();
    });

    test('toString interpolation via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_interpolation_test.count'],
      });
      const rows = result.rawData();
      expect(rows.length).toBe(1);
      expect(rows[0]['sc_interpolation_test.count']).toBeDefined();
    });

    test('groups shorthand access policy via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_groups_shorthand_test.count'],
      });
      const rows = result.rawData();
      expect(rows.length).toBe(1);
      expect(rows[0]['sc_groups_shorthand_test.count']).toBeDefined();
    });

    test('userAttributes shorthand in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_ua_mask_test.count'],
        dimensions: ['sc_ua_mask_test.masked_price'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        // mask.sql is CAST(${userAttributes.tenantId} AS INTEGER)
        // sc_test user has tenantId = '1', so masked_price should be 1
        expect(row['sc_ua_mask_test.masked_price']).toBe('1');
      }
    });

    test('CUBE context in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_cube_mask_test.count'],
        dimensions: ['sc_cube_mask_test.masked_product'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        // mask.sql is ${CUBE}.product_id * -1, so masked_product should be negative
        expect(Number(row['sc_cube_mask_test.masked_product'])).toBeLessThan(0);
      }
    });

    test('userAttributes shorthand in YAML mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['yaml_ua_mask_test.count'],
        dimensions: ['yaml_ua_mask_test.masked_status'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        // sc_test user has tenantId = '1', so masked_status should be actual product_id
        expect(Number(row['yaml_ua_mask_test.masked_status'])).toBeGreaterThan(0);
      }
    });

    test('joined cube reference in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_joined_mask_test.count'],
        dimensions: ['sc_joined_mask_test.masked_order_id'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        // mask.sql references ${orders.id} from a joined cube — the join must be resolved
        expect(Number(row['sc_joined_mask_test.masked_order_id'])).toBeGreaterThan(0);
      }
    });

    test('view: mask.sql with {cube.member} through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_full'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_full']).toBe('-1');
      }
    });

    test('view: mask.sql with {CUBE.member} through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_ref'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_ref']).toBe('-1');
      }
    });

    test('view: mask.sql with {CUBE}.column through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_col'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_col']).toBe('-1');
      }
    });

    test('view: mask.sql with {cube}.column through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_name'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_name']).toBe('-1');
      }
    });
  });

  /**
   * Group-based conditional row filtering test.
   *
   * A view (region_test_view) wraps the region_test cube (backed by
   * line_items). A single access policy for "user_group" uses conditions
   * to check security_context.auth.groups for "region_group" membership:
   *   - If groups.includes('region_group') is true, the first policy
   *     matches and filters rows by product_id using allowedProductIds.
   *   - If !groups.includes('region_group'), the second policy matches
   *     and grants allowAll.
   *
   * The conditions are mutually exclusive (includes vs !includes) so
   * only one policy matches per user, avoiding the union-overlap
   * problem. A user with both user_group and region_group is correctly
   * filtered because the condition on the first policy evaluates to
   * true, and the condition on the second evaluates to false.
   *
   * Two users:
   *   - region_user: groups = ['user_group', 'region_group'],
   *     allowedProductIds = [1, 2]
   *     → sees only rows with product_id in [1, 2]
   *   - region_user_no_filter: groups = ['user_group']
   *     → sees all rows
   */
  describe('RBAC via SQL API region group conditional row filter', () => {
    let regionConn: PgClient;
    let noFilterConn: PgClient;

    beforeAll(async () => {
      regionConn = await createPostgresClient('region_user', 'region_user_password');
      noFilterConn = await createPostgresClient('region_user_no_filter', 'region_user_no_filter_password');
    });

    afterAll(async () => {
      await regionConn.end();
      await noFilterConn.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('user with region_group sees only rows matching their allowed product IDs', async () => {
      const res = await regionConn.query(
        'SELECT * FROM region_test_view ORDER BY id LIMIT 50'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect([1, 2]).toContain(row.product_id);
      }
    });

    test('user without region_group sees all rows (no row filter)', async () => {
      const res = await noFilterConn.query(
        'SELECT * FROM region_test_view ORDER BY id LIMIT 50'
      );
      expect(res.rows.length).toBeGreaterThan(0);
      const productIds = new Set(res.rows.map((r: any) => r.product_id));
      expect(productIds.size).toBeGreaterThan(2);
    });

    test('filtered user count is less than unfiltered user count', async () => {
      const filteredRes = await regionConn.query(
        'SELECT MEASURE(count) as cnt FROM region_test_view'
      );
      const unfilteredRes = await noFilterConn.query(
        'SELECT MEASURE(count) as cnt FROM region_test_view'
      );
      const filteredCount = Number(filteredRes.rows[0].cnt);
      const unfilteredCount = Number(unfilteredRes.rows[0].cnt);
      expect(filteredCount).toBeGreaterThan(0);
      expect(unfilteredCount).toBeGreaterThan(filteredCount);
    });
  });

  describe('RBAC via REST API', () => {
    let client: CubeApi;
    let defaultClient: CubeApi;

    const ADMIN_API_TOKEN = sign({
      auth: {
        username: 'admin',
        userAttributes: {
          region: 'CA',
          city: 'Fresno',
          canHaveAdmin: true,
          minDefaultId: 10000,
        },
        groups: ['admin'],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    beforeAll(async () => {
      client = cubejs(async () => ADMIN_API_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
      defaultClient = cubejs(async () => DEFAULT_API_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
    });

    test('line_items hidden price_dim', async () => {
      let query: Query = {
        measures: ['line_items.count'],
        dimensions: ['line_items.price_dim'],
        order: {
          'line_items.price_dim': 'asc',
        },
      };
      let error = '';

      try {
        await client.load(query, {});
      } catch (e: any) {
        error = e.toString();
      }
      expect(error).toContain('You requested hidden member');

      query = {
        measures: ['line_items_view_no_policy.count'],
        dimensions: ['line_items_view_no_policy.price_dim'],
        order: {
          'line_items_view_no_policy.price_dim': 'asc',
        },
        limit: 10,
      };
      const result = await client.load(query, {});
      expect(result.rawData()).toMatchSnapshot('line_items_view_no_policy_rest');
    });

    test('orders_view and cube with default policy', async () => {
      let error = '';

      try {
        await defaultClient.load({
          measures: ['orders.count'],
        });
      } catch (e: any) {
        error = e.toString();
      }
      expect(error).toContain('You requested hidden member');

      error = '';

      try {
        await defaultClient.load({
          measures: ['orders_view.count'],
          dimensions: ['orders_view.created_at'],
          order: {
            'orders_view.created_at': 'asc',
          },
        });
      } catch (e: any) {
        error = e.toString();
      }
      expect(error).toContain('You requested hidden member');

      const result = await defaultClient.load({
        measures: ['orders_open.count'],
        dimensions: ['orders_open.created_at'],
        order: {
          'orders_open.created_at': 'asc',
        },
        limit: 10
      });
      // order_open should return all values since it has no access policy
      expect(result.rawData()).toMatchSnapshot('orders_open_rest');
    });

    // A filter adds no column to the result, so the hidden member check on the
    // result doesn't cover it: the access policy has to deny the query itself
    test('filter on a hidden cube member next to a member of its view', async () => {
      const viewOnly = await client.load({
        measures: ['orders_view.count'],
      });
      expect(Number(viewOnly.rawData()[0]['orders_view.count'])).toBeGreaterThan(0);

      const filters: Query['filters'][] = [
        [{ member: 'orders.id', operator: 'equals', values: ['10'] }],
        [{ member: 'orders.id', operator: 'gte', values: ['10'] }],
        [{ member: 'orders.id', operator: 'set' }],
        [{ or: [{ member: 'orders.id', operator: 'equals', values: ['10'] }] }],
      ];
      const counts = await Promise.all(filters.map(async (queryFilters) => {
        const filtered = await client.load({
          measures: ['orders_view.count'],
          filters: queryFilters,
        });
        return filtered.rawData().reduce((sum, row) => sum + Number(row['orders_view.count']), 0);
      }));
      expect(counts).toEqual([0, 0, 0, 0]);
    });
  });
});

describe('Cube RBAC Engine [Tesseract]', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    await PostgresDBRunner.loadEcom(db);
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'false',
        NODE_ENV: 'production',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${PG_PORT}`,
        CUBESQL_SQL_PUSH_DOWN: 'true',
      },
      {
        schemaDir: 'rbac/model',
        cubejsConfig: 'rbac/cube.js',
      }
    );
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  describe('Shorthand and mask tests via SQL API [Tesseract]', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('sc_test', 'sc_test_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('userAttributes shorthand in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_ua_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.masked_price).toBe(1);
      }
    });

    test('CUBE context in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_cube_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.masked_product).toBeLessThan(0);
      }
    });

    test('userAttributes shorthand in YAML mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM yaml_ua_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.masked_status).toBeGreaterThan(0);
      }
    });

    test('joined cube reference in mask sql', async () => {
      const res = await connection.query(
        'SELECT * FROM sc_joined_mask_test LIMIT 5'
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.masked_order_id).toBeGreaterThan(0);
      }
    });

    // Reproduces the reported scenario in Tesseract: a view with
    // prefix: true re-exposes cube members whose mask.sql uses different
    // cube reference styles (`{cube.member}`, `{CUBE.member}`,
    // `{CUBE}.column`, `{cube}.column`). Mask.sql must compile against the
    // owning cube so CUBE aliases and cube-name references resolve via the
    // underlying cube, not the view (which doesn't have a join path to
    // itself).
    test('view: mask.sql cross-cube references through prefixed view', async () => {
      const res = await connection.query(
        `SELECT
           view_mask_base_pid_full,
           view_mask_base_pid_cube_ref,
           view_mask_base_pid_cube_col,
           view_mask_base_pid_cube_name,
           view_mask_base_count
         FROM view_mask_test LIMIT 5`
      );
      expect(res.rows.length).toBeGreaterThan(0);

      for (const row of res.rows) {
        expect(row.view_mask_base_pid_full).toBe(-1);
        expect(row.view_mask_base_pid_cube_ref).toBe(-1);
        expect(row.view_mask_base_pid_cube_col).toBe(-1);
        expect(row.view_mask_base_pid_cube_name).toBe(-1);
      }
    });
  });

  describe('Shorthand and mask tests via REST API [Tesseract]', () => {
    let scClient: CubeApi;

    const SC_TEST_TOKEN = sign({
      cubeCloud: {
        userAttributes: {
          tenantId: '1',
        },
        groups: ['1', '2'],
      },
      auth: {
        username: 'sc_test',
        userAttributes: {},
        groups: [],
      },
    }, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
      expiresIn: '2 days'
    });

    beforeAll(async () => {
      scClient = cubejs(async () => SC_TEST_TOKEN, {
        apiUrl: birdbox.configuration.apiUrl,
      });
    });

    test('userAttributes shorthand in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_ua_mask_test.count'],
        dimensions: ['sc_ua_mask_test.masked_price'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['sc_ua_mask_test.masked_price']).toBe('1');
      }
    });

    test('CUBE context in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_cube_mask_test.count'],
        dimensions: ['sc_cube_mask_test.masked_product'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(Number(row['sc_cube_mask_test.masked_product'])).toBeLessThan(0);
      }
    });

    test('userAttributes shorthand in YAML mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['yaml_ua_mask_test.count'],
        dimensions: ['yaml_ua_mask_test.masked_status'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(Number(row['yaml_ua_mask_test.masked_status'])).toBeGreaterThan(0);
      }
    });

    test('joined cube reference in mask sql via REST', async () => {
      const result = await scClient.load({
        measures: ['sc_joined_mask_test.count'],
        dimensions: ['sc_joined_mask_test.masked_order_id'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(Number(row['sc_joined_mask_test.masked_order_id'])).toBeGreaterThan(0);
      }
    });

    test('view: mask.sql {cube.member} through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_full'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_full']).toBe('-1');
      }
    });

    test('view: mask.sql {CUBE.member} through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_ref'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_ref']).toBe('-1');
      }
    });

    test('view: mask.sql {CUBE}.column through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_col'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_col']).toBe('-1');
      }
    });

    test('view: mask.sql {cube}.column through prefixed view via REST', async () => {
      const result = await scClient.load({
        measures: ['view_mask_test.view_mask_base_count'],
        dimensions: ['view_mask_test.view_mask_base_pid_cube_name'],
      });
      const rows = result.rawData();
      expect(rows.length).toBeGreaterThan(0);

      for (const row of rows) {
        expect(row['view_mask_test.view_mask_base_pid_cube_name']).toBe('-1');
      }
    });
  });
});

describe('Cube RBAC Engine [dev mode]', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  const pgPort = 5656;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    await PostgresDBRunner.loadEcom(db);
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'true',
        NODE_ENV: 'dev',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${pgPort}`,
      },
      {
        schemaDir: 'rbac/model',
        cubejsConfig: 'rbac/cube.js',
      }
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('line_items hidden created_at', async () => {
    const meta = await client.meta();
    const dimensions = meta.meta.cubes.find(c => c.name === 'orders')?.dimensions;
    expect(dimensions?.length).toBe(2);

    for (const dim of dimensions || []) {
      expect(dim.isVisible).toBe(false);
      expect(dim.public).toBe(false);
    }
  });

  test('products with no matching policy', async () => {
    const result = await client.load({
      measures: ['products.count'],
    });

    // Querying a cube with no matching access policy should return no data
    expect(result.rawData()).toMatchSnapshot('products_no_policy');
  });
});

describe('Cube RBAC Engine [Python config]', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    await PostgresDBRunner.loadEcom(db);
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'false',
        NODE_ENV: 'production',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${PG_PORT}`,
      },
      {
        schemaDir: 'rbac-python/model',
        cubejsConfig: 'rbac-python/cube.py',
      }
    );
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  describe('RBAC via SQL API [python config]', () => {
    let connection: PgClient;

    beforeAll(async () => {
      connection = await createPostgresClient('admin', 'admin_password');
    });

    afterAll(async () => {
      await connection.end();
    }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

    test('SELECT * from users', async () => {
      const res = await connection.query('SELECT COUNT(city) as count from "users" HAVING (COUNT(1) > 0)');
      // const res = await connection.query('SELECT * FROM users limit 10');
      // This query should return all rows because of the `allow_all` statement
      // It should also exclude the `created_at` dimension as per memberLevel policy
      expect(res.rows).toMatchSnapshot('users_python');
    });

    test('SELECT * from users_view', async () => {
      const res = await connection.query('SELECT * FROM users_view limit 10');
      // Make sure view policies are evaluated correctly in yaml schemas
      expect(res.rows).toMatchSnapshot('users_view_python');
    });
  });
});

describe('Cube RBAC Engine [Python config][dev mode]', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    await PostgresDBRunner.loadEcom(db);
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'true',
        NODE_ENV: 'dev',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${PG_PORT}`,
      },
      {
        schemaDir: 'rbac-python/model',
        cubejsConfig: 'rbac-python/cube.py',
      }
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  test('products with no matching policy', async () => {
    const result = await client.load({
      measures: ['products.count'],
    });

    // Querying a cube with no matching access policy should return no data
    expect(result.rawData()).toMatchSnapshot('products_no_policy_python');
  });
});

// Shared view dimensions are planned only by Tesseract.
(getEnv('nativeSqlPlanner') ? describe : describe.skip)('Cube RBAC Engine [shared view dimensions]', () => {
  jest.setTimeout(60 * 5 * 1000);
  let db: StartedTestContainer;
  let birdbox: BirdBox;
  let client: CubeApi;

  beforeAll(async () => {
    db = await PostgresDBRunner.startContainer({});
    birdbox = await getBirdbox(
      'postgres',
      {
        ...DEFAULT_CONFIG,
        CUBEJS_DEV_MODE: 'false',
        NODE_ENV: 'production',
        //
        CUBEJS_DB_TYPE: 'postgres',
        CUBEJS_DB_HOST: db.getHost(),
        CUBEJS_DB_PORT: `${db.getMappedPort(5432)}`,
        CUBEJS_DB_NAME: 'test',
        CUBEJS_DB_USER: 'test',
        CUBEJS_DB_PASS: 'test',
        //
        CUBEJS_PG_SQL_PORT: `${PG_PORT}`,
      },
      {
        schemaDir: 'rbac-shared-dimensions/model',
        cubejsConfig: 'rbac/cube.js',
      }
    );
    client = cubejs(async () => DEFAULT_API_TOKEN, {
      apiUrl: birdbox.configuration.apiUrl,
    });
  }, JEST_BEFORE_ALL_DEFAULT_TIMEOUT);

  afterAll(async () => {
    await stopIfStarted('birdbox', birdbox);
    await stopIfStarted('db', db);
  }, JEST_AFTER_ALL_DEFAULT_TIMEOUT);

  const load = async (query: Query) => (await client.load(query)).rawData()
    .map(row => Object.fromEntries(Object.entries(row).map(([member, value]) => [member, value === null ? null : String(value)])));

  test('a row filter of the view counts two roles of one fact each on its own date', async () => {
    expect(await load({
      measures: ['subscriptions_2026.purchases_count', 'subscriptions_2026.cancellations_cancellations'],
    })).toEqual([
      { 'subscriptions_2026.purchases_count': '2', 'subscriptions_2026.cancellations_cancellations': '2' },
    ]);
  });

  test('a row filter of the view keeps each role grouped by its own date', async () => {
    expect(await load({
      measures: ['subscriptions_2026.purchases_count', 'subscriptions_2026.cancellations_cancellations'],
      dimensions: ['subscriptions_2026.dt_year'],
    })).toEqual([
      {
        'subscriptions_2026.dt_year': '2026',
        'subscriptions_2026.purchases_count': '2',
        'subscriptions_2026.cancellations_cancellations': '2',
      },
    ]);
  });

  // Counted through carts, by the carts' year, checkouts would be 2.
  test('a row filter of the view counts facts that join each other on their own joins', async () => {
    expect(await load({
      measures: ['shop_2026.carts_count', 'shop_2026.checkouts_count'],
    })).toEqual([
      { 'shop_2026.carts_count': '3', 'shop_2026.checkouts_count': '3' },
    ]);
  });

  test('a default filter of the view counts facts that join each other on their own joins', async () => {
    expect(await load({
      measures: ['shop_default_2026.carts_count', 'shop_default_2026.checkouts_count'],
    })).toEqual([
      { 'shop_default_2026.carts_count': '3', 'shop_default_2026.checkouts_count': '3' },
    ]);
  });
});
