cube(`Customers`, {
  sql: `select 1 as id, 'Berlin' as city`,
  dimensions: {
    city: {
      sql: `city`,
      type: `string`,
    },
  },
});
