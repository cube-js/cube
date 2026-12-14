import type { Cube } from '@cubejs-client/core';

import { unCapitalize } from '../../QueryBuilderV2/utils/uncapitalize';

// Shown until the model loads, or when it has nothing to query.
export const PLACEHOLDER_MEMBER = 'orders.count';
export const PLACEHOLDER_TOKEN = '<token>';

export type SnippetQuery = {
  measures?: string[];
  dimensions?: string[];
};

const isPublic = (item: { public?: boolean }) => item.public !== false;

/**
 * Picks the member the snippets query: the first measure of a view, else of a cube,
 * else the first dimension that needs no granularity.
 */
export function pickSnippetQuery(cubes: Cube[] | null | undefined): SnippetQuery {
  const publicCubes = (cubes || []).filter(isPublic);
  const ordered = [
    ...publicCubes.filter((cube) => cube.type === 'view'),
    ...publicCubes.filter((cube) => cube.type !== 'view'),
  ];

  for (const cube of ordered) {
    const measure = cube.measures.find(isPublic);

    if (measure) {
      return { measures: [measure.name] };
    }
  }

  for (const cube of ordered) {
    const dimension = cube.dimensions.find((d) => isPublic(d) && d.type !== 'time');

    if (dimension) {
      return { dimensions: [dimension.name] };
    }
  }

  return { measures: [PLACEHOLDER_MEMBER] };
}

/**
 * Builds the GraphQL document for a single-member query. The GraphQL API names
 * a cube's field after the cube with a lowercase first letter, and a member's
 * field after the member's short name.
 */
export function toGraphQLQuery(query: SnippetQuery): string {
  const [member] = [...(query.measures || []), ...(query.dimensions || [])];
  const [cubeName, memberName] = member.split('.');

  return `{ cube { ${unCapitalize(cubeName)} { ${memberName} } } }`;
}

export type Endpoints = {
  apiUrl: string;
  restUrl: string;
  graphqlUrl: string;
  wsUrl: string;
};

/**
 * Derives the API endpoints from the URL the Playground is served on, as the Build
 * tab does.
 */
export function getEndpoints(pageUrl: string, basePath: string = '/cubejs-api'): Endpoints {
  const url = new URL(pageUrl);
  const apiBase = `${url.origin}${url.pathname.replace(/\/$/, '')}${basePath}`;

  return {
    apiUrl: `${apiBase}/v1`,
    restUrl: `${apiBase}/v1/load`,
    graphqlUrl: `${apiBase}/graphql`,
    wsUrl: `${url.protocol === 'https:' ? 'wss' : 'ws'}://${url.host}/`,
  };
}

export function restCurl({ token, restUrl, query }: { token: string; restUrl: string; query: SnippetQuery }) {
  return `curl \\
  -H "Authorization: ${token}" \\
  -G \\
  --data-urlencode 'query=${JSON.stringify(query)}' \\
  ${restUrl}`;
}

export function graphqlCurl({ token, graphqlUrl, query }: { token: string; graphqlUrl: string; query: SnippetQuery }) {
  return `curl \\
  -H "Authorization: ${token}" \\
  -H "Content-Type: application/json" \\
  -d '${JSON.stringify({ query: toGraphQLQuery(query) })}' \\
  ${graphqlUrl}`;
}
