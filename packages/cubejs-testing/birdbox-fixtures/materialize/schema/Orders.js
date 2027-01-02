cube('Orders', {
  sql: `
    select 1 as id, 100 as amount, 'new' status, '2024-01-02 10:00:00'::timestamp as created_at
    UNION ALL
    select 2 as id, 200 as amount, 'new' status, '2024-01-10 10:00:00'::timestamp as created_at
    UNION ALL
    select 3 as id, 300 as amount, 'processed' status, '2024-01-16 10:00:00'::timestamp as created_at
    UNION ALL
    select 4 as id, 500 as amount, 'processed' status, '2024-01-20 10:00:00'::timestamp as created_at
    UNION ALL
    select 5 as id, 600 as amount, 'shipped' status, '2024-01-30 10:00:00'::timestamp as created_at
    `,
  measures: {
    count: {
      type: 'count',
    },
    totalAmount: {
      sql: 'amount',
      type: 'sum',
    },
  },
  dimensions: {
    status: {
      sql: 'status',
      type: 'string',
    },
    createdAt: {
      sql: 'created_at',
      type: 'time',
      granularities: {
        // Materialize rejects `week` as an interval unit
        twoWeeks: {
          interval: '2 weeks',
          origin: '2024-01-01',
        },
      },
    },
  },
  preAggregations: {
    orderStatus: {
      measures: [CUBE.count, CUBE.totalAmount],
      dimensions: [CUBE.status],
      refreshKey: {
        every: '1 second',
      }
    },
  },
});
