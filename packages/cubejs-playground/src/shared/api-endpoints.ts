/**
 * The Cube API endpoints of the server that serves the Playground at `pageUrl`.
 */
export function getPlaygroundEndpoints(pageUrl: string, basePath: string = '/cubejs-api') {
  const url = new URL(pageUrl);
  const apiBase = `${url.origin}${url.pathname.replace(/\/$/, '')}${basePath}`;

  return {
    apiUrl: `${apiBase}/v1`,
    restUrl: `${apiBase}/v1/load`,
    graphqlUrl: `${apiBase}/graphql`,
    wsUrl: `${url.protocol === 'https:' ? 'wss' : 'ws'}://${url.host}/`,
  };
}
