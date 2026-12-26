import YAML from 'js-yaml';
import * as t from '@babel/types';
import { parse } from '@babel/parser';
import babelGenerator from '@babel/generator';
import babelTraverse, { NodePath } from '@babel/traverse';

import type { FileContent } from '@cubejs-backend/shared';

import {
  CubePropContextTranspiler,
  transpiledFields,
  transpiledFieldsPatterns,
  TranspilerCubeResolver, TranspilerSymbolResolver
} from './transpilers';
import { PythonParser, transpileSimpleFString } from '../parser/PythonParser';
import { nonStringFields } from './CubeValidator';
import { ErrorReporter } from './ErrorReporter';
import { camelizeCube } from './utils';

type EscapeStateStack = {
  inFormattedStr?: boolean;
  inStr?: boolean;
  inTemplate?: boolean;
  depth?: number;
};

// A `{` in a string opens an expression only if a name follows it. Anything else, like the regex
// quantifier `{2}` or JSON `{"a": 1}`, is text of the string. Sticky, to match at `lastIndex`.
const EXPRESSION_START = /\s*[\p{L}_]/uy;

export class YamlCompiler {
  public constructor(
    protected readonly cubeSymbols: TranspilerSymbolResolver,
    protected readonly cubeDictionary: TranspilerCubeResolver,
    protected readonly viewCompiler: TranspilerSymbolResolver,
  ) {
  }

  public transpileYamlFile(
    file: FileContent,
    errorsReport: ErrorReporter,
  ): FileContent | undefined {
    if (!file.content.trim()) {
      return;
    }

    let parsed: unknown;

    try {
      parsed = YAML.load(file.content);
    } catch (e: unknown) {
      if (e instanceof YAML.YAMLException) {
        // Report it like any other compile error, so it names the file and doesn't hide errors in other files
        errorsReport.error(`Syntax error during YAML parsing: ${e.message}`, file.fileName);
        return;
      }

      throw e;
    }

    if (!parsed) {
      return;
    }

    const yamlObj = parsed as Record<string, Record<string, any>[] | undefined>;
    const transpiledFilesContent: string[] = [];

    for (const key of Object.keys(yamlObj)) {
      if (key === 'cubes') {
        this.checkDuplicateNames(yamlObj.cubes || [], errorsReport, (name) => `Found duplicate cube name '${name}'.`);

        (yamlObj.cubes || []).forEach(({ name, ...cube }: Record<string, any>) => {
          const transpiledCube = this.transpileAndPrepareJsFile('cube', { name, ...cube }, errorsReport);
          transpiledFilesContent.push(transpiledCube);
        });
      } else if (key === 'views') {
        this.checkDuplicateNames(yamlObj.views || [], errorsReport, (name) => `Found duplicate view name '${name}'.`);

        (yamlObj.views || []).forEach(({ name, ...cube }: Record<string, any>) => {
          const transpiledView = this.transpileAndPrepareJsFile('view', { name, ...cube }, errorsReport);
          transpiledFilesContent.push(transpiledView);
        });
      } else if (key === 'view_groups') {
        this.checkDuplicateNames(yamlObj.view_groups || [], errorsReport, (name) => `Found duplicate view group name '${name}'.`);

        (yamlObj.view_groups || []).forEach(({ name, ...viewGroup }: Record<string, any>) => {
          const transpiledViewGroup = this.transpileViewGroup({ name, ...viewGroup });
          transpiledFilesContent.push(transpiledViewGroup);
        });
      } else {
        errorsReport.error(`Unexpected YAML key: ${key}. Only 'cubes', 'views', and 'view_groups' are allowed here.`);
      }
    }

    // eslint-disable-next-line consistent-return
    return {
      fileName: file.fileName,
      content: transpiledFilesContent.join('\n\n'),
    } as FileContent;
  }

  private transpileViewGroup(viewGroupObj: Record<string, any>): string {
    const viewGroupCall = t.callExpression(
      t.identifier('view_group'),
      [t.stringLiteral(viewGroupObj.name), this.viewGroupBodyAst(viewGroupObj)]
    );

    return babelGenerator(viewGroupCall, {}, '').code;
  }

  /**
   * Builds the AST for a (possibly nested) view group definition body. View
   * references inside `includes` are emitted as plain string literals and
   * nested view groups as object literals, so no reference resolution is needed
   * at evaluation time (YAML uses string view names, not bare identifiers).
   */
  private viewGroupBodyAst(viewGroupObj: Record<string, any>, nested = false): t.ObjectExpression {
    const properties: t.ObjectProperty[] = [];

    if (nested && viewGroupObj.name) {
      properties.push(t.objectProperty(t.stringLiteral('name'), t.stringLiteral(viewGroupObj.name)));
    }
    if (viewGroupObj.title) {
      properties.push(t.objectProperty(t.stringLiteral('title'), t.stringLiteral(viewGroupObj.title)));
    }
    if (viewGroupObj.description) {
      properties.push(t.objectProperty(t.stringLiteral('description'), t.stringLiteral(viewGroupObj.description)));
    }
    // Emit `views` and `includes` independently (not else-if) so that a YAML
    // definition that wrongly specifies both still reaches the `viewGroupSchema`
    // mutual-exclusion (oxor) validation instead of being silently coerced.
    if (Array.isArray(viewGroupObj.includes)) {
      properties.push(
        t.objectProperty(
          t.stringLiteral('includes'),
          t.arrayExpression(viewGroupObj.includes.map((item: unknown) => this.viewGroupIncludeAst(item)))
        )
      );
    }
    if (Array.isArray(viewGroupObj.views)) {
      // Legacy `views` parameter, kept for backward compatibility.
      properties.push(
        t.objectProperty(
          t.stringLiteral('views'),
          t.arrayExpression(viewGroupObj.views.map((v: string) => t.stringLiteral(v)))
        )
      );
    }

    return t.objectExpression(properties);
  }

  private viewGroupIncludeAst(item: unknown): t.Expression {
    if (item && typeof item === 'object') {
      // A nested view group definition: keep its `name` inside the body so the
      // evaluator can recognise it as a nested group.
      return this.viewGroupBodyAst(item, true);
    }
    return t.stringLiteral(item as string);
  }

  private transpileAndPrepareJsFile(methodFn: ('cube' | 'view'), cubeObj: Record<string, any>, errorsReport: ErrorReporter): string {
    const yamlAst = this.transformYamlCubeObj(cubeObj, errorsReport);

    const cubeOrViewCall = t.callExpression(t.identifier(methodFn), [t.stringLiteral(cubeObj.name), yamlAst]);

    return babelGenerator(cubeOrViewCall, {}, '').code;
  }

  private transformYamlCubeObj(cubeObj: Record<string, any>, errorsReport: ErrorReporter) {
    camelizeCube(cubeObj);

    const ctx = { cubeName: cubeObj.name };
    cubeObj.measures = this.yamlArrayToObj(cubeObj.measures || [], 'measure', errorsReport, ctx);
    cubeObj.dimensions = this.yamlArrayToObj(cubeObj.dimensions || [], 'dimension', errorsReport, ctx);
    cubeObj.segments = this.yamlArrayToObj(cubeObj.segments || [], 'segment', errorsReport, ctx);
    cubeObj.preAggregations = this.yamlArrayToObj(cubeObj.preAggregations || [], 'preAggregation', errorsReport, ctx);
    cubeObj.hierarchies = this.yamlArrayToObj(cubeObj.hierarchies || [], 'hierarchies', errorsReport, ctx);

    cubeObj.joins = cubeObj.joins || []; // For edge cases where joins are not defined/null

    if (!Array.isArray(cubeObj.joins)) {
      errorsReport.error('joins must be defined as array');
      cubeObj.joins = [];
    }

    return this.transpileYaml(cubeObj, [], cubeObj.name, errorsReport);
  }

  // Parsed YAML: the `extends` branch passes it on as a string and the object branch indexes it unchecked.
  private transpileYaml(obj: any, propertyPath: string[], cubeName: string, errorsReport: ErrorReporter): t.Expression {
    if (transpiledFields.has(propertyPath[propertyPath.length - 1])) {
      const fullPath = propertyPath.join('.');

      for (const p of transpiledFieldsPatterns) {
        if (p.test(fullPath)) {
          // View default filter `member` / `unless` are member references in
          // the view's own namespace — not Python expressions — so they go
          // through the same f-string path as `values`. The view's
          // `includedMembers` are not resolvable at transpile time, so
          // running them through the Python parser would treat the name
          // as an undefined identifier.
          const isViewFilterMember = /^defaultFilters\.\d+\.member$/.test(fullPath);
          const isViewFilterUnless = /^defaultFilters\.\d+\.unless$/.test(fullPath);
          if (typeof obj === 'string' && ['sql', 'sqlTable'].includes(propertyPath[propertyPath.length - 1])) {
            return this.parsePythonIntoArrowFunction(`f"${this.escapeDoubleQuotes(obj)}"`, cubeName, obj, errorsReport);
          } else if (typeof obj === 'string' && isViewFilterMember) {
            return this.parsePythonIntoArrowFunction(`f"${this.escapeDoubleQuotes(obj)}"`, cubeName, obj, errorsReport);
          } else if (typeof obj === 'string') {
            return this.parsePythonIntoArrowFunction(obj, cubeName, obj, errorsReport);
          } else if (Array.isArray(obj)) {
            const treatAsLiteral =
              propertyPath[propertyPath.length - 1] === 'values' || isViewFilterUnless;
            const resultAst = t.program([t.expressionStatement(t.arrayExpression(obj.map(code => {
              let ast: t.Program | t.NullLiteral | t.BooleanLiteral | t.NumericLiteral | null = null;
              // Special case for accessPolicy.rowLevel.filter.values and other values-like fields
              if (treatAsLiteral) {
                if (typeof code === 'string') {
                  ast = this.parsePythonAndTranspileToJs(`f"${this.escapeDoubleQuotes(code)}"`, errorsReport);
                } else if (typeof code === 'boolean') {
                  ast = t.booleanLiteral(code);
                } else if (typeof code === 'number') {
                  ast = t.numericLiteral(code);
                } else if (code instanceof Date) {
                  // Special case when dates are defined in YAML as strings without quotes
                  // YAML parser treats them as Date objects, but for conversion we need them as strings
                  ast = this.parsePythonAndTranspileToJs(`f"${this.escapeDoubleQuotes(code.toISOString())}"`, errorsReport);
                }
              }
              if (ast === null) {
                ast = this.parsePythonAndTranspileToJs(code, errorsReport);
              }
              return this.extractProgramBodyIfNeeded(ast);
            }).filter(ast => !!ast)))]);
            return this.astIntoArrowFunction(resultAst, '', cubeName);
          }
        }
      }
    }

    if (propertyPath[propertyPath.length - 1] === 'extends') {
      const ast = this.parsePythonAndTranspileToJs(obj, errorsReport);
      return this.astIntoArrowFunction(ast, obj, cubeName, name => this.cubeDictionary.resolveCube(name));
    } else if (typeof obj === 'string') {
      let code = obj;

      if (!nonStringFields.has(propertyPath[propertyPath.length - 1])) {
        code = `f"${this.escapeDoubleQuotes(obj)}"`;
      }

      const ast = this.parsePythonAndTranspileToJs(code, errorsReport);
      return this.extractProgramBodyIfNeeded(ast);
    } else if (typeof obj === 'boolean') {
      return t.booleanLiteral(obj);
    } else if (typeof obj === 'number') {
      return t.numericLiteral(obj);
    } else if (obj === null && propertyPath.some(p => p === 'drill_queries' || p === 'drillQueries')) {
      // A drill query filter value, which matches unset values as in a query
      return t.nullLiteral();
    } else if (obj instanceof Date && propertyPath.some(p => p === 'drill_queries' || p === 'drillQueries')) {
      // The YAML parser loads an unquoted date as a UTC Date, which no longer tells a date from a
      // timestamp or keeps its offset, so it can't be passed on as written
      errorsReport.error(
        `Quote the date ${obj.toISOString()} in drill query filter values, e.g. '2024-01-01', ` +
        'so that it is passed on as written'
      );
      return t.stringLiteral(obj.toISOString());
    } else if (obj === null && propertyPath.includes('meta')) {
      return t.nullLiteral();
    }

    if (typeof obj === 'object' && obj !== null) {
      if (Array.isArray(obj)) {
        return t.arrayExpression(obj.map((value, i) => this.transpileYaml(value, propertyPath.concat(i.toString()), cubeName, errorsReport)));
      } else {
        const properties: any[] = [];

        for (const propKey of Object.keys(obj)) {
          const ast = this.transpileYaml(obj[propKey], propertyPath.concat(propKey), cubeName, errorsReport);
          properties.push(t.objectProperty(t.stringLiteral(propKey), ast));
        }

        return t.objectExpression(properties);
      }
    } else {
      throw new Error(`Unexpected input during yaml transpiling: ${JSON.stringify(obj)}`);
    }
  }

  private escapeDoubleQuotes(str: string): string {
    const result: string[] = [];
    const stateStack: EscapeStateStack[] = [];
    const peek = () => stateStack[stateStack.length - 1] || { inStr: true, inFormattedStr: true };

    for (let i = 0; i < str.length; i++) {
      if (str[i] === 'f' && str[i + 1] === '"' && !peek().inStr) {
        i += 1;
        result.push('f"');
        stateStack.push({ inFormattedStr: true, inStr: true });
      } else if (str[i] === '"' && !peek().inStr) {
        result.push('"');
        stateStack.push({ inStr: true });
      } else if (str[i] === '"' && stateStack.length === 0) {
        result.push('\\"');
      } else if (str[i] === '"' && peek().inStr) {
        result.push(str[i]);
        stateStack.pop();
      } else if (str[i] === '`' && stateStack.length === 0) {
        result.push('\\`');
      } else if (str[i] === '`' && peek().inStr) {
        result.push(str[i]);
        stateStack.pop();
      } else if (str[i] === '\\' && ['\\', '{', '}'].includes(str[i + 1]) && peek().inFormattedStr) {
        // Consume the pair, so the second character is not read as a brace or an escape of its own
        result.push(str[i], str[i + 1]);
        i += 1;
      } else if (str[i] === '{' && peek()?.inFormattedStr) {
        EXPRESSION_START.lastIndex = i + 1;

        if (EXPRESSION_START.test(str)) {
          result.push(str[i]);
          stateStack.push({ inTemplate: true, depth: 1 });
        } else {
          result.push('\\{');
        }
      } else if (str[i] === '{' && peek()?.inTemplate) {
        result.push(str[i]);
        const curState = peek();
        curState.depth = (curState.depth || 0) + 1;
      } else if (str[i] === '}' && peek()?.inTemplate) {
        result.push(str[i]);
        const curState = peek();
        curState.depth = (curState.depth || 0) - 1;
        if (curState.depth === 0) {
          stateStack.pop();
        }
      } else {
        result.push(str[i]);
      }
    }
    return result.join('');
  }

  private parsePythonIntoArrowFunction(codeString: string, cubeName: string, originalObj: unknown, errorsReport: ErrorReporter) {
    const ast = this.parsePythonAndTranspileToJs(codeString, errorsReport);
    return this.astIntoArrowFunction(ast as any, codeString, cubeName);
  }

  private parsePythonAndTranspileToJs(codeString: string, errorsReport: ErrorReporter): t.Program | t.NullLiteral {
    if (codeString === '' || codeString === 'f""') {
      return t.nullLiteral();
    }

    const simple = transpileSimpleFString(codeString);
    if (simple) {
      return simple;
    }

    try {
      const pythonParser = new PythonParser(codeString);
      return pythonParser.transpileToJs();
    } catch (e: any) {
      errorsReport.error(`Failed to parse Python expression. Most likely this type of syntax isn't supported yet: ${e.message || e}`);
    }

    return t.nullLiteral();
  }

  private astIntoArrowFunction(input: t.Program | t.NullLiteral, codeString: string, cubeName: string, resolveSymbol?: (name: string) => unknown) {
    const initialJs = babelGenerator(input, {}, codeString).code;

    // Re-parse generated JS to set all necessary parent paths
    const ast = parse(
      initialJs,
      {
        sourceType: 'script',
        plugins: ['objectRestSpread'],
      },
    );

    resolveSymbol = resolveSymbol || (n => this.viewCompiler.resolveSymbol(cubeName, n) ||
      this.cubeSymbols.resolveSymbol(cubeName, n) ||
      this.cubeSymbols.isCurrentCube(n));

    const traverseObj = {
      Program: (babelPath: NodePath<t.Program>) => {
        CubePropContextTranspiler.replaceValueWithArrowFunction(
          <(name: string) => unknown>resolveSymbol,
          babelPath.get('body')[0].get('expression') as NodePath
        );
      },
    };

    babelTraverse(ast, traverseObj);

    const body: any = ast.program.body[0];
    return body?.expression;
  }

  private checkDuplicateNames(items: any[], errorsReport: ErrorReporter, message: (name: string) => string) {
    const names = items
      .map(item => item?.name)
      .filter((name): name is string => name != null);

    const seen = new Set<string>();

    for (const name of names) {
      if (seen.has(name)) {
        errorsReport.error(message(name));
      }
      seen.add(name);
    }
  }

  private yamlArrayToObj(
    yamlArray: unknown,
    memberType: string,
    errorsReport: ErrorReporter,
    ctx: { cubeName: string; parent?: { type: string; name: string } }
  ) {
    if (!Array.isArray(yamlArray)) {
      errorsReport.error(`${memberType}s must be defined as array`);
      return {};
    }

    // Check for duplicate names
    this.checkDuplicateNames(yamlArray, errorsReport, (name) => {
      if (ctx.parent) {
        return `Found duplicate ${memberType} '${name}' in ${ctx.parent.type} '${ctx.parent.name}' in cube '${ctx.cubeName}'.`;
      }

      return `Member names must be unique within a cube. Found duplicate ${memberType} '${name}' in cube '${ctx.cubeName}'.`;
    });

    const remapped = yamlArray.map(({ name, indexes, granularities, timeShift, ...rest }) => {
      if (!name) {
        errorsReport.error(`name isn't defined for ${memberType}: ${JSON.stringify(rest)}`);
        return {};
      }

      const res = { [name]: {} };
      if (memberType === 'preAggregation' && indexes) {
        indexes = this.yamlArrayToObj(indexes || [], 'preAggregation.index', errorsReport, {
          cubeName: ctx.cubeName,
          parent: { type: 'pre-aggregation', name }
        });
        res[name] = { indexes, ...res[name] };
      }

      if (memberType === 'dimension' && granularities) {
        granularities = this.yamlArrayToObj(granularities || [], 'dimension.granularity', errorsReport, {
          cubeName: ctx.cubeName,
          parent: { type: 'time dimension', name }
        });
        res[name] = { granularities, ...res[name] };
      }

      if (timeShift) {
        this.checkDuplicateNames(
          timeShift,
          errorsReport,
          (shiftName) => `Time shift names must be unique within a ${memberType}. Found duplicate time shift '${shiftName}' in ${memberType} '${name}' in cube '${ctx.cubeName}'.`
        );

        res[name] = { timeShift, ...res[name] };
      }

      res[name] = { ...res[name], ...rest };

      return res;
    });

    return remapped.reduce((a, b) => ({ ...a, ...b }), {});
  }

  private extractProgramBodyIfNeeded(ast: t.Node) {
    if (t.isProgram(ast)) {
      const body: any = ast?.body[0];
      return body?.expression;
    }

    return ast;
  }
}
