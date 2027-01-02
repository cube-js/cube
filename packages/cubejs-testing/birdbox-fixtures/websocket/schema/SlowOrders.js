cube('SlowOrders', {
  sql: 'SELECT 1 AS id, pg_sleep(4)',

  measures: {
    count: {
      type: 'count',
    },
  },

  dimensions: {
    id: {
      sql: 'id',
      type: 'number',
      primaryKey: true,
    },
  },
});
