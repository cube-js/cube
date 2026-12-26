cube(`OrdersPAPartitionBounds`, {
  sql: `
    select 1 as id, 5 as amount, '2024-03-10T10:00:00'::timestamp as created_at
    UNION ALL
    select 2 as id, 100 as amount, '2024-03-31T23:59:59.9995'::timestamp as created_at
    UNION ALL
    select 3 as id, 20 as amount, '2024-04-01T00:00:00'::timestamp as created_at
    UNION ALL
    select 4 as id, 30 as amount, '2024-04-15T09:00:00'::timestamp as created_at
  `,

  preAggregations: {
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
