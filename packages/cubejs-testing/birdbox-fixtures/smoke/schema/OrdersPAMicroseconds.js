cube(`OrdersPAMicroseconds`, {
  sql: `
    select 1 as id, 5 as amount, '2024-03-10T10:00:00'::timestamp as created_at
    UNION ALL
    select 2 as id, 7 as amount, '2024-04-30T12:00:00.123456'::timestamp as created_at
  `,

  preAggregations: {
    // No buildRangeEnd: the build range ends at the newest row
    ordersByDay: {
      measures: [CUBE.totalAmount],
      timeDimension: CUBE.createdAt,
      granularity: `day`,
      partitionGranularity: `month`,
      refreshKey: {
        every: `1 hour`,
      },
    },
  },

  measures: {
    totalAmount: {
      sql: `amount`,
      type: `sum`,
    },
  },

  dimensions: {
    id: {
      sql: `id`,
      type: `number`,
      primaryKey: true,
    },

    createdAt: {
      sql: `created_at`,
      type: `time`,
    },
  },
});
