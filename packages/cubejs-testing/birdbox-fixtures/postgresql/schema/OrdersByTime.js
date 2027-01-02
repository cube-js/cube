cube(`OrdersByTime`, {
  sql: `
  select 1 as id, 'new' status, '2024-01-04 23:59:00'::timestamptz created_at
  UNION ALL
  select 2 as id, 'new' status, '2024-01-05 00:00:00'::timestamptz created_at
  UNION ALL
  select 3 as id, 'shipped' status, '2024-01-05 15:00:00'::timestamptz created_at
  UNION ALL
  select 4 as id, 'shipped' status, '2024-01-06 00:00:00'::timestamptz created_at
  `,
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
      public: true,
    },
    status: {
      sql: `status`,
      type: `string`,
    },
    createdAt: {
      sql: `created_at`,
      type: `time`,
    },
  },
});
