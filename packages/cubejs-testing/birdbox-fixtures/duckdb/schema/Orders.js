cube(`Orders`, {
  sql: `
  select id, amount, status, created_at, completed_at, is_paid from (
    select 1 as id, 100 as amount, 'new' status, TIMESTAMPTZ '2020-01-01 00:00:00' created_at, TIMESTAMPTZ '2020-02-01 12:00:00' completed_at, TRUE as is_paid
    UNION ALL
    select 2 as id, 200 as amount, 'new' status, TIMESTAMPTZ '2020-01-02 00:00:00' created_at, TIMESTAMPTZ '2020-02-02 12:00:00' completed_at, TRUE as is_paid
    UNION ALL
    select 3 as id, 300 as amount, 'processed' status, TIMESTAMPTZ '2020-01-03 00:00:00' created_at, TIMESTAMPTZ '2020-03-01 12:00:00' completed_at, TRUE as is_paid
    UNION ALL
    select 4 as id, 500 as amount, 'processed' status, TIMESTAMPTZ '2020-01-04 00:00:00' created_at, TIMESTAMPTZ '2020-03-02 12:00:00' completed_at, FALSE as is_paid
    UNION ALL
    select 5 as id, 600 as amount, 'shipped' status, TIMESTAMPTZ '2020-01-05 00:00:00' created_at, TIMESTAMPTZ '2020-03-03 12:00:00' completed_at, FALSE as is_paid
  )
  `,
  measures: {
    count: {
      type: `count`,
      drillMembers: [amount],
      drill_queries: [
        {
          name: `by_status`,
          members: [status, count],
          // Not in alphabetical order, which a response could fall back to
          order: { status: `asc`, count: `desc` },
          limit: 2,
          filters: [{ member: amount, operator: `gte`, values: [`200`] }],
        },
      ],
    },
    totalAmount: {
      sql: `amount`,
      type: `sum`,
    },
    avgAmount: {
      sql: `amount`,
      type: `avg`,
    },
    statusList: {
      sql: `status`,
      type: `string`,
    },
    lastStatus: {
      sql: `MAX(status)`,
      type: `string`,
    },
    hasUnpaidOrders: {
      sql: `BOOL_OR(NOT is_paid)`,
      type: `boolean`,
    },
    maxCreatedAt: {
      sql: `MAX(created_at)`,
      type: `time`,
    },
    toRemove: {
      type: `count`,
    },
  },
  dimensions: {
    status: {
      sql: `status`,
      type: `string`,
    },
    amount: {
      sql: `amount`,
      type: `number`,
    },
    isPaid: {
      sql: `is_paid`,
      type: `boolean`,
    },
    createdAt: {
      sql: `created_at`,
      type: `time`,
      granularities: {
        twoDayByOrigin: {
          interval: `2 day`,
          origin: `2020-01-01`,
        },
        oneWeek: {
          interval: `1 week`,
        },
      },
    },
    completedAt: {
      sql: `completed_at`,
      type: `time`,
    },
    shippedAt: {
      sql: `CASE WHEN status = 'shipped' THEN completed_at END`,
      type: `time`,
    },
  },
});
