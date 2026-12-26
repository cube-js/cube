/* eslint-disable no-underscore-dangle,camelcase */
import {
  ErrorListener, CommonTokenStream, CharStream, RuleNode, Recognizer, RecognitionException, DFA, ATNConfigSet, Token,
} from 'antlr4';
import * as t from '@babel/types';

import Python3Lexer from './Python3Lexer';
import Python3Parser, {
  // eslint-disable-next-line camelcase
  File_inputContext,
  Double_string_template_atomContext,
  String_templateContext,
  AtomContext,
  Atom_exprContext,
  Expr_stmtContext,
  TrailerContext,
  VfpdefContext,
  VarargslistContext,
  LambdefContext,
  Single_string_template_atomContext,
  ArglistContext,
  CallArgumentsContext,
  // eslint-disable-next-line camelcase
  Not_testContext,
  // eslint-disable-next-line camelcase
  And_testContext,
  // eslint-disable-next-line camelcase
  Or_testContext,
} from './Python3Parser';
import { UserError } from '../compiler/UserError';
import Python3ParserVisitor from './Python3ParserVisitor';

const nodeVisitor = <R>(visitor: { visitNode: (node: RuleNode, children: R[]) => R }): Python3ParserVisitor<R> => ({
  // TODO null -- note used?
  visit: () => <any>null,
  visitTerminal: <any>null,
  visitErrorNode: <any>null,
  visitChildren(node) {
    if (!node) {
      return <any>null;
    }

    const result: R[] = [];
    if ((node as any).children) {
      for (let i = 0; i < (node as any).children.length; i++) {
        const child: any = (node as any).children[i];
        if (child && child.children && child.children.length > 0) {
          result.push(child.accept(this));
        }
      }
    }
    return visitor.visitNode(node, result);
  }
});

const templateLiteral = (children: any[]): t.TemplateLiteral => {
  if (children[children.length - 1].type === 'TemplateElement') {
    children[children.length - 1].tail = true;
  } else {
    children.push(t.templateElement({ raw: '', cooked: '' }));
  }
  if (children[0].type !== 'TemplateElement') {
    children.unshift(t.templateElement({ raw: '', cooked: '' }));
  }
  return t.templateLiteral(children.filter(c => c.type === 'TemplateElement'), children.filter(c => c.type !== 'TemplateElement'));
};

// Python keywords that start an expression, so they can't be read as the name a member reference starts with
const EXPRESSION_KEYWORDS = new Set(['None', 'True', 'False', 'not', 'lambda', 'await', 'yield']);

const EXPRESSION_START_TOKENS = new Set([
  Python3Lexer.OPEN_BRACE, Python3Lexer.OPEN_PAREN, Python3Lexer.OPEN_BRACK, Python3Lexer.COMMA,
]);

// Keyword tokens are the ones whose literal name is a word, such as 'from'
const KEYWORD_TOKENS = new Set(
  Python3Lexer.literalNames.flatMap((literal, type) => (literal && /^'[A-Za-z]+'$/.test(literal) ? [type] : []))
);

/**
 * Reads a keyword as a name where a member reference needs one: after a dot, as in `CUBE.from`, and where it
 * starts an expression, as in `{from}`, unless the keyword itself can start an expression there.
 */
class MemberNameLexer extends Python3Lexer {
  protected previousTokenType: number | undefined;

  public reset(): void {
    this.previousTokenType = undefined;
    super.reset();
  }

  public nextToken(): Token {
    const token = super.nextToken();

    if (KEYWORD_TOKENS.has(token.type)) {
      const afterDot = this.previousTokenType === Python3Lexer.DOT;
      const startsExpression = this.previousTokenType === undefined ||
        EXPRESSION_START_TOKENS.has(this.previousTokenType);

      if (afterDot || (startsExpression && !EXPRESSION_KEYWORDS.has(token.text))) {
        token.type = Python3Lexer.NAME;
      }
    }

    if (token.channel === Token.DEFAULT_CHANNEL) {
      this.previousTokenType = token.type;
    }

    return token;
  }
}

// Words that a script outside strict mode can't use as an identifier, other than the literals `null`, `true` and
// `false`. Words reserved only in strict mode, such as `package` or `static`, stay identifiers.
const JS_RESERVED_WORDS = new Set([
  'break', 'case', 'catch', 'class', 'const', 'continue', 'debugger', 'default', 'delete', 'do', 'else', 'enum',
  'export', 'extends', 'finally', 'for', 'function', 'if', 'import', 'in', 'instanceof', 'new', 'return', 'super',
  'switch', 'this', 'throw', 'try', 'typeof', 'var', 'void', 'while', 'with',
]);

/**
 * A bare name that is a reserved word in JavaScript, such as `class` or `default`, can't be emitted as an
 * identifier, so it refers to the member of the current cube, as `CUBE.class` does.
 */
const nameReference = (name: string): t.Expression => (
  JS_RESERVED_WORDS.has(name)
    ? t.memberExpression(t.identifier('CUBE'), t.identifier(name))
    : t.identifier(name)
);

// f"..." whose text has no quote, backslash, backtick or brace, and whose {...} hold only dotted names
const SIMPLE_F_STRING = /^f"((?:[^"\\`{}]|\{[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*\})*)"$/;
const SIMPLE_F_STRING_PART = /\{([\w.]+)\}|[^{]+/g;

/**
 * Builds the ANTLR parser's AST for the simple f-strings most of a YAML model is made of, without
 * the parser, which dominates YAML transpilation. Unlike the parser's lexer, it keeps a last text
 * run of f, F, fr or rf, as the native transpiler does. Returns null for anything else.
 */
export function transpileSimpleFString(codeString: unknown): t.Program | null {
  const match = typeof codeString === 'string' && codeString.match(SIMPLE_F_STRING);
  if (!match || !match[1]) {
    return null;
  }

  const children: any[] = [];

  for (const [part, path] of match[1].matchAll(SIMPLE_F_STRING_PART)) {
    if (path) {
      const names = path.split('.');
      // Adjacent expressions are left to the parser, which reports them as an error
      if (EXPRESSION_KEYWORDS.has(names[0]) || (children.length && children[children.length - 1].type !== 'TemplateElement')) {
        return null;
      }

      children.push(names.slice(1).reduce<t.Expression>(
        (expr, n) => t.memberExpression(expr, t.identifier(n)),
        nameReference(names[0])
      ));
    } else {
      children.push(t.templateElement({ raw: part, cooked: part }));
    }
  }

  return t.program([t.expressionStatement(templateLiteral(children))]);
}

interface SyntaxError {
  msg: string;
  column: number;
  err: any;
  line: number;
  recognizer: any;
  offendingSymbol: any;
}

export class PythonParser {
  // eslint-disable-next-line camelcase
  protected readonly ast: File_inputContext;

  protected errors: SyntaxError[] = [];

  public constructor(
    protected readonly codeString: string
  ) {
    this.ast = this.parse();
  }

  protected parse() {
    const { codeString } = this;

    const chars = new CharStream(codeString);
    chars.getText = (start, stop) => {
      if (stop >= chars.size) {
        stop = chars.size - 1;
      }

      if (start >= chars.size) {
        return '';
      } else {
        return codeString.slice(start, stop + 1);
      }
    };

    const { errors } = this;

    class ExprErrorListener<TSymbol> implements ErrorListener<TSymbol> {
      public syntaxError(
        recognizer: Recognizer<TSymbol>,
        offendingSymbol: TSymbol,
        line: number,
        column: number,
        msg: string,
        err: RecognitionException | undefined
      ) {
        errors.push({
          msg, column, err, line, recognizer, offendingSymbol
        });
      }

      public reportAmbiguity(
        recognizer: Recognizer<TSymbol>,
        dfa: DFA,
        startIndex: number,
        stopIndex: number,
        exact: boolean,
        ambigAlts: unknown,
        configs: ATNConfigSet
      ) {
        // Optional: log ambiguity warnings if needed
      }

      public reportAttemptingFullContext(
        recognizer: Recognizer<TSymbol>,
        dfa: DFA,
        startIndex: number,
        stopIndex: number,
        conflictingAlts: unknown,
        configs: ATNConfigSet
      ) {
        // Optional: log full context attempts if needed
      }

      public reportContextSensitivity(
        recognizer: Recognizer<TSymbol>,
        dfa: DFA,
        startIndex: number,
        stopIndex: number,
        prediction: number,
        configs: ATNConfigSet
      ) {
        // Optional: log context sensitivity if needed
      }
    }

    const lexer = new MemberNameLexer(chars);
    lexer.removeErrorListeners();
    lexer.addErrorListener(new ExprErrorListener());

    const commonTokenStream = new CommonTokenStream(lexer);

    const parser = new Python3Parser(
      commonTokenStream
    );
    parser.buildParseTrees = true;
    parser.removeErrorListeners();
    parser.addErrorListener(new ExprErrorListener());

    return parser.file_input();
  }

  public transpileToJs(): t.Program {
    return this.ast.accept(nodeVisitor<any>({
      visitNode: (node, children) => {
        const singleNodeReturn = () => {
          if (children.length === 1) {
            return children[0];
          } else {
            throw new UserError(`Unsupported Python multiple children node: ${node.constructor.name}: ${node.getText()}`);
          }
        };

        if (node instanceof File_inputContext) {
          return t.program(children);
        } else if (node instanceof Expr_stmtContext) {
          if (children.length === 1) {
            return t.expressionStatement(children[0]);
          } else {
            throw new UserError(`Unsupported Python multiple children node: ${node.constructor.name}: ${node.getText()}`);
          }
        } else if (
          node instanceof Double_string_template_atomContext ||
          node instanceof Single_string_template_atomContext
        ) {
          if ((node.test() || node.star_expr()) && children.length === 1) {
            return children[0];
          }
          return t.templateElement({ raw: node.getText(), cooked: node.getText() });
        } else if (node instanceof String_templateContext) {
          return templateLiteral(children);
        } else if (node instanceof Atom_exprContext) {
          if (children.length === 1) {
            return children[0];
          } else if (children.length > 1) {
            let expr = children[0];

            for (let i = 1; i < children.length; i++) {
              if (children[i].call) {
                expr = t.callExpression(expr, children[i].call);
              } else if (children[i].identifier) {
                expr = t.memberExpression(expr, children[i].identifier);
              } else {
                throw new Error(`Unexpected trailer child: ${children[i]}`);
              }
            }
            return expr;
          } else {
            throw new UserError(`Empty Python atom_expr node: ${node.constructor.name}: ${node.getText()}`);
          }
        } else if (node instanceof AtomContext) {
          const name = node.NAME();
          const stringList = node.STRING_list();
          const number = node.NUMBER();

          if (name) {
            return nameReference(name.getText());
          } else if (stringList && stringList.length) {
            return t.stringLiteral(stringList.map(s => this.stripQuotes(s.getText())).join(''));
          } else if (number) {
            const numText = number.getText();
            const numValue = parseFloat(numText);
            return t.numericLiteral(numValue);
          } else {
            return singleNodeReturn();
          }
        } else if (node instanceof CallArgumentsContext) {
          const argsList = node.arglist();
          if (argsList) {
            // arglist have a single child: arguments _list_
            const args = children[0];
            return { call: args };
          } else {
            return { call: [] };
          }
        } else if (node instanceof TrailerContext) {
          const name = node.NAME();
          const argsList = node.callArguments();
          if (argsList) {
            // trailer with callArguments have a single child: CallArgumentsContext
            // which was already processed (see other if branch)
            return children[0];
          } else if (name) {
            return { identifier: t.identifier(name.getText()) };
          } else {
            throw new UserError(`Unsupported Python Trailer children node: ${node.constructor.name}: ${node.getText()}`);
          }
        } else if (node instanceof VfpdefContext) {
          const name = node.NAME();
          if (name && (JS_RESERVED_WORDS.has(name.getText()) || ['null', 'true', 'false'].includes(name.getText()))) {
            throw new UserError(`Rename the lambda parameter ${name.getText()}: it is a reserved word in JavaScript`);
          } else if (name) {
            return t.identifier(name.getText());
          } else {
            throw new UserError(`Unsupported Python vfpdef children node: ${node.constructor.name}: ${node.getText()}`);
          }
        } else if (node instanceof VarargslistContext) {
          return { args: children };
        } else if (node instanceof LambdefContext) {
          return t.arrowFunctionExpression(children[0].args, children[1]);
        } else if (node instanceof Not_testContext) {
          if (node.getChildCount() === 1) {
            return children[0];
          }
          return t.unaryExpression('!', children[0]);
        } else if (node instanceof And_testContext) {
          if (children.length === 1) {
            return children[0];
          }
          return children.reduce((left, right) => t.logicalExpression('&&', left, right));
        } else if (node instanceof Or_testContext) {
          if (children.length === 1) {
            return children[0];
          }
          return children.reduce((left, right) => t.logicalExpression('||', left, right));
        } else if (node instanceof ArglistContext) {
          return children;
        } else {
          return singleNodeReturn();
        }
      }
    }));
  }

  public stripQuotes(text: string): string {
    if (text[0] === '"' && text[text.length - 1] === '"' || text[0] === '\'' && text[text.length - 1] === '\'') {
      return text.slice(1, text.length - 1);
    } else {
      return text;
    }
  }

  public canParse() {
    return !this.errors.length;
  }

  public throwErrorsIfAny() {
    if (this.errors.length) {
      throw new UserError(
        `Python Parsing Error:\n${this.errors.map(({ msg, column, line }) => `${line}:${column} ${msg}`).join('\n')}`
      );
    }
  }
}
