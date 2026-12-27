// `PaymentAccountsPA` and `PaymentsPA` join each other, so either can be the join root. The
// rollup lists its members starting from `PaymentsPA`, while by name `PaymentAccountsPA` goes first.
cube(`PaymentsPA`, {
  sql: `
    select 1 as id, 1 as account_id, 100 as amount, 'card' as service, '2024-01-01'::timestamptz as created_at
    UNION ALL
    select 2 as id, 1 as account_id, 200 as amount, 'wire' as service, '2024-01-02'::timestamptz as created_at
    UNION ALL
    select 3 as id, 2 as account_id, 300 as amount, 'card' as service, '2024-02-01'::timestamptz as created_at
  `,

  joins: {
    PaymentAccountsPA: {
      relationship: `many_to_one`,
      sql: `${CUBE}.account_id = ${PaymentAccountsPA.id}`,
    },
  },

  preAggregations: {
    byDay: {
      measures: [CUBE.totalAmount],
      dimensions: [CUBE.createdAt, CUBE.service, PaymentAccountsPA.name],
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

    service: {
      sql: `service`,
      type: `string`,
    },

    createdAt: {
      sql: `created_at`,
      type: `time`,
    },
  },
});

cube(`PaymentAccountsPA`, {
  sql: `
    select 1 as id, 'acme' as name
    UNION ALL
    select 2 as id, 'globex' as name
  `,

  joins: {
    PaymentsPA: {
      relationship: `one_to_many`,
      sql: `${CUBE.id} = ${PaymentsPA}.account_id`,
    },
  },

  dimensions: {
    id: {
      sql: `id`,
      type: `number`,
      primaryKey: true,
    },

    name: {
      sql: `name`,
      type: `string`,
    },
  },
});

view(`PaymentsPAView`, {
  cubes: [{
    join_path: PaymentsPA,
    includes: [`totalAmount`, `service`, `createdAt`],
  }, {
    join_path: PaymentsPA.PaymentAccountsPA,
    includes: [`name`],
  }],
});
