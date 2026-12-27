cube(`OrdersSourceFallback`, {
  sql: `SELECT * FROM public.orders`,

  preAggregations: {
    // Built for February to May 2020 only: a query outside reads public.orders
    byMonth: {
      measures: [count],
      timeDimension: completedAt,
      granularity: `month`,
      partitionGranularity: `month`,
      buildRangeStart: {
        sql: `SELECT DATE('2020-02-01')`,
      },
      buildRangeEnd: {
        sql: `SELECT DATE('2020-05-31')`,
      },
      fallbackToSourceOutsideBuildRange: true,
      refreshKey: {
        every: '1 day'
      },
    },
  },

  measures: {
    count: {
      type: `count`,
    },
  },

  dimensions: {
    id: {
      sql: `id`,
      type: `number`,
      primaryKey: true,
    },

    completedAt: {
      sql: `completed_at`,
      type: `time`,
    },
  },
});
