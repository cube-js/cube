/**
 * Strings, quoted names and comments, whose semicolons don't end a statement, and the semicolon
 * that does. An unclosed one goes on to the end, so that no text is scanned twice.
 */
const SQL_TOKENS = /'(?:[^']|'')*(?:'|$)|"(?:[^"]|"")*(?:"|$)|--[^\n]*|\/\*(?:[^*]|\*(?!\/))*(?:\*\/|$)|;/g;

const PROJECT_FILE_PREFIX = 'file://';

const IDENTIFIER = '(?:"(?:[^"]|"")+"|[A-Za-z_][\\w$]*)';
const CREATE_TABLE_IF_NOT_EXISTS = new RegExp(
  `^CREATE\\s+TABLE\\s+IF\\s+NOT\\s+EXISTS\\s+(${IDENTIFIER})\\s*\\.\\s*(${IDENTIFIER})(?=[\\s(])`,
  'i'
);

const isComment = (token: string) => token.startsWith('--') || token.startsWith('/*');

function stringLiterals(sql: string): { token: string, value: string }[] {
  return (sql.match(SQL_TOKENS) ?? [])
    .filter(token => token.startsWith('\''))
    .map(token => ({ token, value: token.slice(1, -1).replace(/''/g, '\'') }));
}

/** Comments are left out of the statements. */
export function splitStatements(sql: string): string[] {
  const statements = [''];
  let position = 0;

  for (const { 0: token, index } of sql.matchAll(SQL_TOKENS)) {
    statements[statements.length - 1] += sql.slice(position, index);
    position = index + token.length;

    if (token === ';') {
      statements.push('');
    } else {
      statements[statements.length - 1] += isComment(token) ? ' ' : token;
    }
  }
  statements[statements.length - 1] += sql.slice(position);

  return statements.map(statement => statement.trim()).filter(Boolean);
}

const redactUrl = (url: string) => url
  .replace(/\?[^]*$/, '?...')
  .replace(/^([^:]*:\/\/)[^/]*@/, '$1');

/**
 * Drops user names, passwords and query strings, which is where signed URLs have their keys, from
 * an error about `statement`. Its own URLs can have spaces, which end any other URL.
 */
export function redactUrls(error: string, statement: string): string {
  return stringLiterals(statement)
    .filter(({ value }) => value.includes('://'))
    .reduce((text, { token, value }) => [value, token.slice(1, -1)].reduce(
      (redacted, url) => redacted.split(url).join(redactUrl(url)),
      text
    ), error)
    .replace(/:\/\/\S+/g, redactUrl);
}

/** The name as the Postgres dialect reads it */
function identifierValue(identifier: string): string {
  return identifier.startsWith('"') ? identifier.slice(1, -1).replace(/""/g, '"') : identifier.toLowerCase();
}

/** Table that the statement creates only if there is none yet */
export function tableCreatedIfNotExists(statement: string): { schema: string, table: string } | undefined {
  const match = statement.match(CREATE_TABLE_IF_NOT_EXISTS);

  return match ? { schema: identifierValue(match[1]), table: identifierValue(match[2]) } : undefined;
}

/** Paths in the `'file://path'` strings of a statement */
export function projectFiles(statement: string): string[] {
  return stringLiterals(statement)
    .filter(({ value }) => value.startsWith(PROJECT_FILE_PREFIX))
    .map(({ value }) => value.slice(PROJECT_FILE_PREFIX.length));
}

/** Replaces `'file://path'` strings of a statement with the locations of the paths. */
export function replaceProjectFiles(statement: string, locationOf: (path: string) => string): string {
  return statement.replace(SQL_TOKENS, token => {
    const [path] = projectFiles(token);

    return path === undefined ? token : `'${locationOf(path)}'`;
  });
}
