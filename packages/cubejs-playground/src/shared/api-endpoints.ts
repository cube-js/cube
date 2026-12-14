export function buildApiUrl(apiUrl: string, basePath: string = '/cubejs-api'): string {
  return `${apiUrl}${basePath}/v1`;
}

/**
 * Keeps the page path, so a Playground behind a proxy at /dev/ gets /dev/cubejs-api;
 * drops the hash route.
 */
export function getPlaygroundEndpoints(pageUrl: string, basePath: string = '/cubejs-api') {
  const url = new URL(pageUrl);
  const serverUrl = `${url.origin}${url.pathname.replace(/\/$/, '')}`;
  const apiUrl = buildApiUrl(serverUrl, basePath);

  return {
    apiUrl,
    restUrl: `${apiUrl}/load`,
    graphqlUrl: `${serverUrl}${basePath}/graphql`,
    wsUrl: `${url.protocol === 'https:' ? 'wss' : 'ws'}://${url.host}${url.pathname}`,
  };
}
