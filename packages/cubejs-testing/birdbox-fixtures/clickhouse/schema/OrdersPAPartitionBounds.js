cube(`OrdersPAPartitionBounds`, {
  sql: `
    select 1 as id, 5 as amount, toDateTime64('2024-03-10 12:00:00', 6, 'UTC') as created_at
    UNION ALL
    select 2 as id, 1000 as amount, toDateTime64('2024-03-31 23:59:59.999200', 6, 'UTC') as created_at
    UNION ALL
    select 3 as id, 100 as amount, toDateTime64('2024-03-31 23:59:59.999500', 6, 'UTC') as created_at
    UNION ALL
    select 4 as id, 20 as amount, toDateTime64('2024-04-01 00:00:00', 6, 'UTC') as created_at
    UNION ALL
    select 5 as id, 30 as amount, toDateTime64('2024-04-15 12:00:00', 6, 'UTC') as created_at
  `,

  preAggregations: {
    ordersByDay: {
      measures: [CUBE.totalAmount],
      dimensions: [CUBE.id],
      timeDimension: CUBE.createdAt,
      granularity: `day`,
      partitionGranularity: `month`,
      refreshKey: {
        every: `1 hour`,
      },
      // ClickHouse requires one
      indexes: {
        byId: {
          columns: [CUBE.id],
        },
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
