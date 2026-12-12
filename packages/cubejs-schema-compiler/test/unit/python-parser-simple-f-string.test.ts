import babelGenerator from '@babel/generator';
import * as t from '@babel/types';

import { PythonParser, transpileSimpleFString } from '../../src/parser/PythonParser';

const withoutPositions = (node: t.Node) => JSON.parse(JSON.stringify(node, (key, value) => (
  ['loc', 'start', 'end', 'extra'].includes(key) ? undefined : value
)));

describe('transpileSimpleFString', () => {
  it.each([
    'f"count"',
    'f"{CUBE}.id"',
    'f"{CUBE}.customer_id = {customers.id}"',
    'f"{orders.amount} / NULLIF({count}, 0)"',
    'f"CASE WHEN {amount} < 100 THEN \'small\' ELSE \'large\' END"',
    'f"{a.b.c}"',
    'f"x{a}"',
    'f"{a}x"',
    'f"{x}.rf"',
    'f"multi\nline {CUBE}.x\n"',
    'f"$ {x}"',
    'f"100%"',
    'f"  padded  "',
    // Keywords that name a member
    'f"{from}"',
    'f"{CUBE.from} = {orders.class}"',
    'f"{x.True}"',
    // Reserved words of JavaScript that name a member
    'f"{class}"',
    'f"{default}.x"',
    'f"{true}"',
  ])('matches the parser for %s', (code) => {
    const fast = transpileSimpleFString(code);
    const parsed = new PythonParser(code).transpileToJs();

    expect(fast).not.toBeNull();
    expect(withoutPositions(fast!)).toEqual(withoutPositions(parsed));
    expect(babelGenerator(fast!).code).toEqual(babelGenerator(parsed).code);
  });

  // The parser's lexer reads a last text run of f, F, fr or rf plus the closing quote as the end
  // token and drops it, or throws when nothing is left. The native transpiler (ruff) keeps the text.
  it.each([
    ['f"F"', '`F`;'],
    ['f"f"', '`f`;'],
    ['f"rf"', '`rf`;'],
    ['f"FR"', '`FR`;'],
    ['f"{x}f"', `\`\${x}f\`;`],
  ])('keeps the text the parser drops in %s', (code, expected) => {
    expect(babelGenerator(transpileSimpleFString(code)!).code).toEqual(expected);
  });

  it.each([
    // Not an f-string
    'CUBE.id',
    '"plain"',
    'f""',
    // Quotes, escapes and backticks need the lexer
    'f"{CUBE}.\\"quoted\\""',
    'f"\\`tick\\`"',
    'f"back\\\\slash"',
    // Anything but a dotted name inside braces
    'f"{x()}"',
    'f"{ x }"',
    'f"{1x}"',
    'f"{x.1}"',
    'f"{a + b}"',
    'f"{\'lit\'}"',
    // Keywords that start an expression parse differently from names
    'f"{None}"',
    'f"{lambda}"',
    // Adjacent expressions and an unclosed brace are reported by the parser
    'f"{a}{b}"',
    'f"a{b"',
    // The parser reads a lone } as text, but the regex doesn't try to
    'f"a}b"',
  ])('leaves %s to the parser', (code) => {
    expect(transpileSimpleFString(code)).toBeNull();
  });
});

describe('PythonParser', () => {
  it.each([
    // Keywords that name a member, after a dot and where a reference starts
    ['f"{f(from, class)}"', `\`\${f(from, CUBE.class)}\`;`],
    ['f(a.from, import)', 'f(a.from, CUBE.import);'],
    ['from', 'from;'],
    // Keywords used as keywords
    ['f(a, not b)', 'f(a, !b);'],
    ['a and not b or c', 'a && !b || c;'],
    ['x.filter(lambda y, z: y)', 'x.filter((y, z) => y);'],
    // A reserved word only in strict mode stays an identifier
    ['f"{package.id}"', `\`\${package.id}\`;`],
  ])('transpiles %s', (code, expected) => {
    expect(babelGenerator(new PythonParser(code).transpileToJs()).code).toEqual(expected);
  });
});
