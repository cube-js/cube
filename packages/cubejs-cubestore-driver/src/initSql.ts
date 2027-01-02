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

/** Drops user names, passwords and query strings, which is where signed URLs have their keys. */
export function redactUrls(text: string): string {
  return text.replace(/:\/\/[^\s'")]*/g, url => url
    .replace(/\?.*$/, '?...')
    .replace(/^:\/\/[^/]*@/, '://'));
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

/** Replaces `'file://path'` strings of a statement with the locations that `upload` returns for the paths. */
export async function replaceProjectFiles(statement: string, upload: (path: string) => Promise<string>): Promise<string> {
  let replaced = '';
  let position = 0;

  for (const { 0: token, index } of statement.matchAll(SQL_TOKENS)) {
    if (token.startsWith(`'${PROJECT_FILE_PREFIX}`)) {
      const path = token.slice(1 + PROJECT_FILE_PREFIX.length, -1).replace(/''/g, '\'');
      replaced += `${statement.slice(position, index)}'${await upload(path)}'`;
      position = index + token.length;
    }
  }

  return replaced + statement.slice(position);
}
