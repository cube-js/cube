cube(`Orders`, {
  sql: `
    select 1 as id, 100 as amount, 'new' status
    UNION ALL
    select 2 as id, 200 as amount, 'new' status
    UNION ALL
    select 3 as id, 300 as amount, 'processed' status
    UNION ALL
    select 4 as id, 500 as amount, 'processed' status
    UNION ALL
    select 5 as id, 600 as amount, 'shipped' status
  `,

  preAggregations: {
    // Lands in Cube Store, in CUBEJS_CUBESTORE_PRE_AGGREGATIONS_SCHEMA
    byStatus: {
      measures: [CUBE.count, CUBE.totalAmount],
      dimensions: [CUBE.status],
      refreshKey: {
        every: `1 hour`,
      },
    },
    // Built only by the jobs API test, which checks a job finds its table in Cube Store
    byIdForJobs: {
      measures: [CUBE.count],
      dimensions: [CUBE.id],
      refreshKey: {
        every: `1 hour`,
      },
    },
    // Table names are built from the alias, which must resolve the schema too
    byIdAliased: {
      sqlAlias: `by_id_al`,
      measures: [CUBE.totalAmount],
      dimensions: [CUBE.id],
      refreshKey: {
        every: `1 hour`,
      },
    },
  },

  measures: {
    count: {
      type: `count`,
    },

    totalAmount: {
      sql: `amount`,
      type: `sum`,
    },
  },

  dimensions: {
    id: {
      sql: `id`,
      type: `number`,
    },

    status: {
      sql: `status`,
      type: `string`,
    },
  },
});
