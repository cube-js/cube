import type { Cube } from '@cubejs-client/core';

import { unCapitalize } from '../../QueryBuilderV2/utils';

// Shown until the model loads, or when it has nothing to query.
export const PLACEHOLDER_MEMBER = 'orders.count';
export const PLACEHOLDER_TOKEN = '<token>';

export type SnippetQuery = { measures: [string] } | { dimensions: [string] };

const isPublic = (item: { public?: boolean }) => item.public !== false;

// A time member needs a granularity in GraphQL, so the snippets skip it
const isQueryable = (member: { public?: boolean; type: string }) => isPublic(member) && member.type !== 'time';

/**
 * Picks the member the snippets query: the first measure of a view, else of a cube,
 * else the first dimension.
 */
export function pickSnippetQuery(cubes: Cube[] | null | undefined): SnippetQuery {
  const publicCubes = (cubes || []).filter(isPublic);
  const ordered = [
    ...publicCubes.filter((cube) => cube.type === 'view'),
    ...publicCubes.filter((cube) => cube.type !== 'view'),
  ];

  const measure = ordered.flatMap((cube) => cube.measures).find(isQueryable);

  if (measure) {
    return { measures: [measure.name] };
  }

  const dimension = ordered.flatMap((cube) => cube.dimensions).find(isQueryable);

  if (dimension) {
    return { dimensions: [dimension.name] };
  }

  return { measures: [PLACEHOLDER_MEMBER] };
}

/**
 * The GraphQL API names a cube's field after the cube with a lowercase first
 * letter, and a member's field after the member's short name.
 */
export function toGraphQLQuery(query: SnippetQuery): string {
  const [member] = 'measures' in query ? query.measures : query.dimensions;
  const [cubeName, memberName] = member.split('.');

  return `{ cube { ${unCapitalize(cubeName)} { ${memberName} } } }`;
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

export function initCubeApi({ token, apiUrl }: { token: string; apiUrl: string }) {
  return `import cube from '@cubejs-client/core';
const cubeApi = cube(
  '${token}',
  { apiUrl: '${apiUrl}' }
);`;
}

export function loadResultSet(query: SnippetQuery) {
  return `const resultSet = await cubeApi.load(${JSON.stringify(query, null, 2)});`;
}

export function reactResultSet(query: SnippetQuery) {
  return `import { useCubeQuery } from '@cubejs-client/react';
// ...
const { resultSet, isLoading, error, progress } = useCubeQuery(${JSON.stringify(query, null, 2)});`;
}
