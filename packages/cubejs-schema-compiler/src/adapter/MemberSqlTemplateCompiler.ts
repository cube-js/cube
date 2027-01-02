/* eslint-disable no-use-before-define */

/**
 * Stateless compiler for a member's user-written `sql` function.
 *
 * It invokes the function with recording proxies (the `{CUBE}`,
 * `FILTER_PARAMS`, `FILTER_GROUP`, `SECURITY_CONTEXT`, `SQL_UTILS`, `WATERMARKS` arguments the
 * data model expects) and returns the produced SQL template together with the
 * dependencies the function touched, as plain data:
 *
 *   {
 *     template: string | string[],
 *     symbolPaths: string[][],                       // {arg:N}
 *     filterParams: [{ cube_name, name, time_shift_name, column }],   // {fp:N}
 *     filterGroups: [{ filterParams: [...] }],       // {fg:N}
 *     securityContextValues: string[]                // {sv:N}, WATERMARKS too
 *   }
 *
 * Member references are returned as recorded paths — the caller resolves them
 * to symbols. SECURITY_CONTEXT is resolved eagerly here against the provided
 * context.
 *
 * A FILTER_PARAMS `column` is a plain string, or — when the data model gave a
 * callback — a recording of its own in the same shape, with the filter values it
 * takes as `{fpv:N}` placeholders and `valueParamsCount` of them. A callback
 * taking its values through a rest parameter is returned as the bare function.
 *
 * The module holds no planner state — `securityContext` and `sqlUtils` are
 * passed in — so it can be unit-tested in isolation.
 */

import { QUERY_CONTEXT_ONLY_IN_CASE } from '../compiler/QueryContext';
import { UserError } from '../compiler/UserError';
import { isFilterParamsPathStep } from '../compiler/utils';
import { watermarksProxy } from '../compiler/WatermarksProxy';

const ARG_PREFIX = 'arg';
const FILTER_PARAM_PREFIX = 'fp';
const FILTER_GROUP_PREFIX = 'fg';
const SECURITY_VALUE_PREFIX = 'sv';
const FILTER_VALUE_PREFIX = 'fpv';

type AnyFunction = (...args: any[]) => any;

export type FilterParamColumn = string | CompiledColumnCallback | AnyFunction;

export type FilterParamItem = {
  cube_name: string;
  name: string;
  time_shift_name: string | null;
  column: FilterParamColumn;
};

export type FilterGroupItem = {
  filterParams: FilterParamItem[];
};

export type Recording = {
  symbolPaths: string[][];
  filterParams: FilterParamItem[];
  filterGroups: FilterGroupItem[];
  securityContextValues: string[];
};

export type CompiledColumnCallback = Recording & {
  template: string | string[];
  valueParamsCount: number;
};

/**
 * Returned by a member `sql` function in place of SQL text. Dialects spell the
 * literal differently, so the planner renders it.
 */
export class BooleanLiteral {
  public constructor(public readonly value: boolean) {}
}

export type CompiledMemberSql = Recording & {
  // A boolean stands for a `BooleanLiteral`
  template: string | string[] | boolean;
};

type RecordingState = {
  target: Recording;
};

type FilterParamBinding = {
  __member: FilterParamItem;
  toString: () => string;
};

type SecurityParam =
  | { kind: 'none' }
  | { kind: 'string'; value: string }
  | { kind: 'vec'; values: string[] };

function placeholder(prefix: string, index: number): string {
  return `{${prefix}:${index}}`;
}

// The proxies handed to the member's `sql` function are captured by any
// `FILTER_PARAMS` column callback it declares, so a nested compile cannot hand
// them a different state. They record into `state.target`, which
// `compileColumnCallback` swaps for the duration of that compile.
function emptyRecording(): Recording {
  return {
    symbolPaths: [],
    filterParams: [],
    filterGroups: [],
    securityContextValues: [],
  };
}

// Returns the index of an equal path if it already exists, otherwise appends
// and returns the new index. Paths are short arrays of strings, compared by
// value, so repeated references collapse to a single placeholder.
export function uniqueInsertPath(paths: string[][], path: string[]): number {
  const key = JSON.stringify(path);

  for (let i = 0; i < paths.length; i++) {
    if (JSON.stringify(paths[i]) === key) {
      return i;
    }
  }
  paths.push(path);
  return paths.length - 1;
}

export function uniqueInsertString(values: string[], value: string): number {
  const i = values.indexOf(value);
  if (i !== -1) {
    return i;
  }
  values.push(value);
  return values.length - 1;
}

// ---- member reference (`{CUBE}` / nested paths / `.sql`) --------------------

function memberReferenceProxy(path: string[], state: RecordingState): object {
  return new Proxy({}, {
    get(_target, prop) {
      if (typeof prop !== 'string') {
        // Symbol access (e.g. Symbol.toPrimitive) — return undefined so JS
        // falls back to toString/valueOf for string coercion.
        return undefined;
      }
      if (prop === 'sql') {
        const index = uniqueInsertPath(state.target.symbolPaths, [...path, '__sql_fn']);
        const ph = placeholder(ARG_PREFIX, index);
        return () => ph;
      }
      if (prop === 'toString' || prop === 'valueOf') {
        const index = uniqueInsertPath(state.target.symbolPaths, path);
        const ph = placeholder(ARG_PREFIX, index);
        return () => ph;
      }
      return memberReferenceProxy([...path, prop], state);
    },
  });
}

// ---- FILTER_PARAMS / FILTER_GROUP ------------------------------------------

// Declared parameters of a column callback: how many filter values it can take,
// and whether it takes them as a rest parameter. `Function.length` stops at the
// first defaulted parameter, so the parameter list is read from the source.
function declaredValueParams(fn: AnyFunction): { count: number; rest: boolean; inner: string } {
  const source = fn.toString();
  const open = source.indexOf('(');
  const arrow = source.indexOf('=>');
  if (open === -1 || (arrow !== -1 && arrow < open)) {
    // `v => …`, a single parameter without parentheses.
    return { count: 1, rest: false, inner: '' };
  }

  let depth = 0;
  let close = -1;

  for (let i = open; i < source.length; i++) {
    const ch = source[i];
    if (ch === '(' || ch === '[' || ch === '{') {
      depth++;
    } else if (ch === ')' || ch === ']' || ch === '}') {
      depth--;
      if (depth === 0 && ch === ')') {
        close = i;
        break;
      }
    }
  }
  if (close === -1) {
    return { count: 0, rest: false, inner: source };
  }

  const inner = source.slice(open + 1, close);
  const params: string[] = [];
  let start = 0;
  depth = 0;

  for (let i = 0; i <= inner.length; i++) {
    const ch = inner[i];
    if (ch === '(' || ch === '[' || ch === '{') {
      depth++;
    } else if (ch === ')' || ch === ']' || ch === '}') {
      depth--;
    }
    if (i === inner.length || (ch === ',' && depth === 0)) {
      const param = inner.slice(start, i).trim();
      if (param) {
        params.push(param);
      }
      start = i + 1;
    }
  }

  return { count: params.length, rest: params.some(p => p.startsWith('...')), inner };
}

// Parsing the parameter list can come up short — a bound or native function
// exposes no list, and a `)` inside a comment or a string default ends the scan
// early. Too few placeholders would render the missing values as `undefined`, so
// a count is trusted only when nothing could have thrown the scan off.
//
// `Function.length` counts the parameters before the first defaulted one, so it
// catches a scan that stopped short of that point and nothing after it. Past
// there only the text can vouch: a list holding neither a string nor a comment
// has nothing for the scan to trip over. A list that does holds a callback back
// to the render-time path, where every unreadable list already goes.
function valueParamsAreCertain(fn: AnyFunction, count: number, inner: string): boolean {
  if (fn.toString().includes('[native code]')) {
    return false;
  }
  if (count < fn.length) {
    return false;
  }
  return !/['"`]|\/\*|\/\//.test(inner);
}

// Compiles a column callback into a template of its own: its filter values
// become `{fpv:N}` placeholders and whatever it references is recorded into its
// own lists, so the placeholders it emits index its own dependencies rather than
// the enclosing member's. A rest parameter consumes as many values as the query
// happens to supply, which a fixed set of placeholders cannot express, so such a
// callback is left for the caller to invoke at render time.
function compileColumnCallback(column: AnyFunction, state: RecordingState): CompiledColumnCallback | AnyFunction {
  const { count, rest, inner } = declaredValueParams(column);
  if (rest || !valueParamsAreCertain(column, count, inner)) {
    return column;
  }

  const values: string[] = [];

  for (let i = 0; i < count; i++) {
    values.push(placeholder(FILTER_VALUE_PREFIX, i));
  }

  const recording = emptyRecording();
  const outer = state.target;
  state.target = recording;

  try {
    const template = parseTemplateResult(column(...values));
    return { template, valueParamsCount: count, ...recording };
  } finally {
    state.target = outer;
  }
}

// Under `time_shifts` every string reads as the name of a shift, so the
// properties JS reads when it coerces an object to a string are reserved, and
// so is `filter` — writing it there is the plain form with `time_shifts.`
// inserted by mistake.
const NOT_SHIFT_NAMES = new Set(['toString', 'valueOf', 'filter']);

// A `.filter(...)` binding on one member, optionally addressing one of the
// member's time shifts.
function filterBinding(cubeName: string, name: string, timeShiftName: string | null, state: RecordingState) {
  return (column: string | AnyFunction): FilterParamBinding => {
    const item: FilterParamItem = {
      cube_name: cubeName,
      name,
      time_shift_name: timeShiftName,
      column: typeof column === 'function' ? compileColumnCallback(column, state) : column,
    };
    const toString = () => {
      const index = state.target.filterParams.length;
      state.target.filterParams.push(item);
      return placeholder(FILTER_PARAM_PREFIX, index);
    };
    // `__member` lets FILTER_GROUP recover the item; `toString` records and
    // yields the {fp:N} placeholder on coercion.
    return { __member: item, toString };
  };
}

// `FILTER_PARAMS.<cube>[.<alias>...].<member>` binds the member as the query
// filters it; `.time_shifts.<name>` binds it as a stage shifted by that name reads it.
function filterParamsItemProxy(cubeName: string, name: string, state: RecordingState): object {
  return new Proxy({}, {
    get(_t, prop) {
      if (prop === 'filter') {
        return filterBinding(cubeName, name, null, state);
      }
      if (prop === 'time_shifts' || prop === 'timeShifts') {
        return new Proxy({}, {
          get(_t2, timeShiftName) {
            if (typeof timeShiftName !== 'string' || NOT_SHIFT_NAMES.has(timeShiftName)) {
              return () => {
                throw new Error(
                  `FILTER_PARAMS.${cubeName}.${name}.time_shifts needs the name of a time shift: `
                  + 'FILTER_PARAMS.<cube>.<member>.time_shifts.<name>.filter(...)'
                );
              };
            }
            return { filter: filterBinding(cubeName, name, timeShiftName, state) };
          },
        });
      }
      if (isFilterParamsPathStep(prop)) {
        return filterParamsItemProxy(`${cubeName}.${name}`, prop, state);
      }
      return Reflect.get(_t, prop);
    },
  });
}

function filterParamsProxy(state: RecordingState): object {
  return new Proxy({}, {
    get(_t, cubeName) {
      return new Proxy({}, {
        get(_t2, memberName) {
          return filterParamsItemProxy(cubeName as string, memberName as string, state);
        },
      });
    },
  });
}

function filterGroupFn(state: RecordingState) {
  return (...args: FilterParamBinding[]): string => {
    const filterParams = args.map(arg => {
      if (!arg || typeof arg.__member === 'undefined') {
        throw new Error('FILTER_GROUP expects FILTER_PARAMS args to be passed.');
      }
      return arg.__member;
    });
    const index = state.target.filterGroups.length;
    state.target.filterGroups.push({ filterParams });
    return placeholder(FILTER_GROUP_PREFIX, index);
  };
}

// ---- SECURITY_CONTEXT ------------------------------------------------------

function coerceScalarToString(value: unknown): string {
  if (typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number') {
    return `${value}`;
  }
  if (typeof value === 'boolean') {
    return `${value}`;
  }
  throw new Error('Invalid param for security context');
}

// Coercion used by `.filter()` — falsy scalars collapse to "no value".
function coerceFilterValue(value: unknown): SecurityParam {
  if (value === undefined || value === null) {
    return { kind: 'none' };
  }
  if (Array.isArray(value)) {
    return { kind: 'vec', values: value.map(coerceScalarToString) };
  }
  if (typeof value === 'string') {
    return value === '' ? { kind: 'none' } : { kind: 'string', value };
  }
  if (typeof value === 'number') {
    return value === 0 || Number.isNaN(value) ? { kind: 'none' } : { kind: 'string', value: `${value}` };
  }
  if (typeof value === 'boolean') {
    return value ? { kind: 'string', value: 'true' } : { kind: 'none' };
  }
  throw new Error('Invalid param for security context');
}

// Coercion used by toString/valueOf — keeps all non-null values.
function coerceToStringValue(value: unknown): string[] | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (Array.isArray(value)) {
    return value.map(coerceScalarToString);
  }
  if (typeof value === 'string') {
    return [value];
  }
  if (typeof value === 'number') {
    return [`${value}`];
  }
  if (typeof value === 'boolean') {
    return [`${value}`];
  }
  return null;
}

function recordSecurityValue(value: string, state: RecordingState): string {
  return placeholder(SECURITY_VALUE_PREFIX, uniqueInsertString(state.target.securityContextValues, value));
}

function securityFilterFn(value: unknown, required: boolean, state: RecordingState) {
  const param = coerceFilterValue(value);
  return (column: string | AnyFunction): string => {
    if (param.kind === 'string') {
      const ph = recordSecurityValue(param.value, state);
      if (typeof column === 'function') {
        return column(ph);
      }
      if (typeof column === 'string') {
        return `${column} = ${ph}`;
      }
      return '';
    }
    if (param.kind === 'vec') {
      if (param.values.length === 0) {
        if (typeof column === 'function') {
          return column([]);
        }
        return '1 = 0';
      }
      const phs = param.values.map(v => recordSecurityValue(v, state));
      if (typeof column === 'function') {
        return column(phs);
      }
      if (typeof column === 'string') {
        return `${column} IN (${phs.join(', ')})`;
      }
      return '';
    }
    // none
    if (required) {
      throw new Error(`Filter for ${column} is required`);
    }
    return '1 = 1';
  };
}

function securityToStringFn(value: unknown, state: RecordingState) {
  const values = coerceToStringValue(value);
  return () => {
    if (values === null) {
      return '';
    }
    return values.map(v => recordSecurityValue(v, state)).join(',');
  };
}

function securityContextProxy(value: unknown, state: RecordingState): object {
  return new Proxy({}, {
    get(_t, prop) {
      if (typeof prop !== 'string') {
        return undefined;
      }
      // Methods coerce the current value lazily — only on access, so reading a
      // nested object property does not attempt to coerce the object itself.
      if (prop === 'filter') {
        return securityFilterFn(value, false, state);
      }
      if (prop === 'requiredFilter') {
        return securityFilterFn(value, true, state);
      }
      if (prop === 'unsafeValue') {
        return () => value;
      }
      if (prop === 'toString' || prop === 'valueOf') {
        return securityToStringFn(value, state);
      }
      const propertyValue = value != null && typeof value === 'object' ? (value as Record<string, unknown>)[prop] : undefined;
      return securityContextProxy(propertyValue, state);
    },
  });
}

// ---- entry point -----------------------------------------------------------

function buildArg(
  argName: string,
  state: RecordingState,
  securityContext: unknown,
  sqlUtils: unknown,
  watermark?: (group: string) => string,
): unknown {
  if (argName === 'FILTER_PARAMS') {
    return filterParamsProxy(state);
  }
  if (argName === 'FILTER_GROUP') {
    return filterGroupFn(state);
  }
  if (argName === 'SECURITY_CONTEXT' || argName === 'security_context' || argName === 'securityContext') {
    return securityContextProxy(securityContext, state);
  }
  if (argName === 'SQL_UTILS') {
    return sqlUtils;
  }
  if (argName === 'QUERY_CONTEXT') {
    throw new UserError(QUERY_CONTEXT_ONLY_IN_CASE);
  }
  if (argName === 'WATERMARKS') {
    if (!watermark) {
      throw new UserError('WATERMARKS is only available in the SQL of cubes and their pre-aggregations');
    }
    // A security value renders as a query param, which the orchestrator replaces
    return watermarksProxy(group => recordSecurityValue(watermark(group), state));
  }
  return memberReferenceProxy([argName], state);
}

function parseTemplateResult(result: unknown): string | string[] {
  if (Array.isArray(result)) {
    return result.map(r => `${r}`);
  }
  if (result === null || result === undefined) {
    return '';
  }
  return `${result}`;
}

/**
 * @param sqlFn the member's `sql` function from the data model
 * @param argNames its argument names (CUBE, FILTER_PARAMS, ...)
 * @param securityContext the request security context object
 * @param sqlUtils the SQL_UTILS object passed through to the template
 * @param watermark the param `WATERMARKS.<group>` stands for, called only when the function takes it
 */
export function compileMemberSql(
  sqlFn: AnyFunction,
  argNames: string[],
  securityContext?: unknown,
  sqlUtils?: unknown,
  watermark?: (group: string) => string,
): CompiledMemberSql {
  const root = emptyRecording();
  const state = { target: root };

  const args = argNames.map(name => buildArg(name, state, securityContext, sqlUtils, watermark));
  const result = sqlFn(...args);
  const template = result instanceof BooleanLiteral ? result.value : parseTemplateResult(result);

  return { template, ...root };
}
