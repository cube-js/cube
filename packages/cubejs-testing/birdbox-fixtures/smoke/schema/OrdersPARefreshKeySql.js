cube(`OrdersPARefreshKeySql`, {
  sql: `
    select 1 as id, '2024-01-01T10:00:00'::timestamp as created_at
    UNION ALL
    select 2 as id, '2024-01-02T10:00:00'::timestamp as created_at
  `,

  // The same but for the SQL of their refresh keys
  preAggregations: {
    first: {
      measures: [CUBE.count],
      timeDimension: CUBE.createdAt,
      granularity: `day`,
      refreshKey: {
        every: `1 hour`,
        sql: `SELECT 111 AS k`,
      },
    },
    second: {
      measures: [CUBE.count],
      timeDimension: CUBE.createdAt,
      granularity: `day`,
      refreshKey: {
        every: `1 hour`,
        sql: `SELECT 222 AS k`,
      },
    },
  },

  measures: {
    count: {
      type: `count`,
    },
  },

  dimensions: {
    createdAt: {
      sql: `created_at`,
      type: `time`,
    },
  },
});
