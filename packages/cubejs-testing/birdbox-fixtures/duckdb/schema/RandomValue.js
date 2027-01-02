// The value changes each time the query runs, so a repeated value comes from the cache
cube(`RandomValue`, {
  sql: `select cast(uuid() as varchar) as value`,
  refresh_key: {
    every: `1 day`,
  },
  dimensions: {
    value: {
      sql: `value`,
      type: `string`,
    },
  },
});
