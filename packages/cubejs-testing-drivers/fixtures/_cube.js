const driverOptions = {
  // Labels the statements in Snowflake QUERY_HISTORY, so test load can be told apart in usage stats.
  snowflake: { queryTag: { tenant: 'cube-ci-oss', deployment: 'testing-drivers' } },
  // By default the client waits 800ms before each request for the state of a query, which is most
  // of the run time of the suite.
  trino: { checkInterval: 50 },
  // In seconds. By default the pause between the checks of a query grows by 500ms each time.
  athena: { pollMaxInterval: 0.2 },
};

const dbType = process.env.CUBEJS_DB_TYPE;

module.exports = {
  contextToApiScopes: async (
    securityContext,
    defaultPermissions,
  ) => {
    defaultPermissions.push('jobs');
    return defaultPermissions;
  },
  ...(driverOptions[dbType] ? {
    driverFactory: () => ({ type: dbType, ...driverOptions[dbType] }),
  } : {}),
};
