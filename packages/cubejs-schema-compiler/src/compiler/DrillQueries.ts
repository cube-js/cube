import { UserError } from './UserError';
import { CubeSymbols } from './CubeSymbols';

export type DrillQueryOrderDirection = 'asc' | 'desc';

export type DrillQueryFilter =
  { member: string; operator: string; values?: unknown[] } |
  { and: DrillQueryFilter[] } |
  { or: DrillQueryFilter[] };

export type DrillQueryConfig = {
  name: string;
  title: string;
  description?: string;
  icon?: string;
  members: string[];
  membersGrouped: {
    dimensions: string[];
    measures: string[];
  };
  order?: Record<string, DrillQueryOrderDirection>;
  limit?: number;
  filters?: DrillQueryFilter[];
};

/**
 * The model as drill queries see it: works on both the cube symbols built
 * before views include their members and the fully evaluated cubes.
 */
export interface DrillQueryModel {
  /** `true` for a view, `false` for a cube, `undefined` when neither exists */
  isView(cubeName: string): boolean | undefined;
  member(cubeName: string, memberName: string): { kind: 'dimensions' | 'measures' | 'segments'; type?: string } | undefined;
  memberSets(cubeName: string): Array<{ name: string; members: unknown }>;
  /** The cubes a cube `extends`, nearest first */
  ancestors(cubeName: string): string[];
  /** The cube a declared join (by its name, or its alias when it has one) leads to */
  joinTarget(cubeName: string, joinName: string): { cube: string; aliased: boolean } | undefined;
  funcArguments(fn: Function): string[];
}

/** A member a name resolved to */
export type DrillTarget = {
  /** What identifies the member in its scope: the join path for a cube, the qualified name for a view */
  key: string;
  /** The name in the query format: `cube.member`, `view.member`, or an alias path such as `orders.customer.city` */
  name: string;
  kind: 'dimensions' | 'measures';
  type?: string;
  /** The cube or view that defines the member, and its name there */
  owner: string;
  member: string;
  /** Reached through a join alias, so `name` is an alias path */
  aliased?: boolean;
};

type ResolvedFilter =
  { member: DrillTarget; operator: string; values?: unknown[] } |
  { and: ResolvedFilter[] } |
  { or: ResolvedFilter[] };

export type ResolvedDrillQuery = {
  name: string;
  title?: string;
  description?: string;
  icon?: string;
  limit?: number;
  members: DrillTarget[];
  order: Array<[DrillTarget, DrillQueryOrderDirection]>;
  filters: ResolvedFilter[];
};

const REFERENCE_PATH = Symbol('cube.drillQueryReferencePath');

// A JS model writes members as references (`members: [id, users.city]`): the
// transpiler wraps them into a function whose arguments are every identifier
// used. Each argument becomes a reference that collects the path read off it.
function reference(path: string[]): unknown {
  return new Proxy(Object.create(null), {
    get(_target, prop) {
      if (prop === REFERENCE_PATH) {
        return path;
      }
      if (prop === Symbol.toPrimitive || prop === 'toString') {
        return () => path.join('.');
      }
      if (typeof prop === 'symbol') {
        return undefined;
      }
      return reference([...path, prop]);
    },
  });
}

function nameOf(value: unknown): string | undefined {
  if (typeof value === 'string') {
    return value;
  }
  if (value && typeof value === 'object') {
    const path = (value as Record<symbol, unknown>)[REFERENCE_PATH];
    if (Array.isArray(path)) {
      return path.join('.');
    }
  }
  return undefined;
}

function evaluate(value: unknown, model: DrillQueryModel): unknown {
  if (typeof value === 'function') {
    return value(...model.funcArguments(value).map(arg => reference([arg])));
  }
  return value;
}

function names(value: unknown, model: DrillQueryModel, what: string): string[] {
  const evaluated = evaluate(value, model);
  if (!Array.isArray(evaluated)) {
    throw new UserError(`${what} must be a list of member names`);
  }
  return evaluated.map(item => {
    const name = nameOf(item);
    if (!name) {
      throw new UserError(`${what} must be a list of member names, found ${JSON.stringify(item)}`);
    }
    return name;
  });
}

type RawFilter = { member: string; operator: string; values?: unknown[] } | { and: RawFilter[] } | { or: RawFilter[] };

function rawFilters(value: unknown, model: DrillQueryModel, what: string): RawFilter[] {
  if (!Array.isArray(value)) {
    throw new UserError(`${what} must be a list of filters`);
  }
  return value.map((filter): RawFilter => {
    if (!filter || typeof filter !== 'object') {
      throw new UserError(`${what} must be a list of filters, found ${JSON.stringify(filter)}`);
    }
    if (Array.isArray(filter.and)) {
      return { and: rawFilters(filter.and, model, what) };
    }
    if (Array.isArray(filter.or)) {
      return { or: rawFilters(filter.or, model, what) };
    }
    const member = nameOf(evaluate(filter.member, model));
    if (!member || typeof filter.operator !== 'string') {
      throw new UserError(`${what}: each filter needs a member and an operator`);
    }
    return {
      member,
      operator: filter.operator,
      ...(filter.values !== undefined ? { values: filter.values } : {}),
    };
  });
}

function rawOrder(value: unknown, what: string): Array<[string, string]> {
  if (value === undefined || value === null) {
    return [];
  }
  const entries: unknown[][] = Array.isArray(value) ? value : Object.entries(value);
  return entries.map(entry => {
    const name = Array.isArray(entry) ? nameOf(entry[0]) : undefined;
    if (!name || !Array.isArray(entry) || (entry[1] !== 'asc' && entry[1] !== 'desc')) {
      throw new UserError(`${what} must map members to asc or desc`);
    }
    return [name, entry[1]];
  });
}

// The filter operators of the query format, as the API gateway lists them in `query.ts`
const DATE_OPERATORS = new Set(['inDateRange', 'notInDateRange', 'onTheDate', 'beforeDate', 'beforeOrOnDate', 'afterDate', 'afterOrOnDate']);
const STRING_OPERATORS = new Set(['contains', 'notContains', 'startsWith', 'notStartsWith', 'endsWith', 'notEndsWith']);
const COMPARISON_OPERATORS = new Set(['gt', 'gte', 'lt', 'lte']);
const ANY_TYPE_OPERATORS = new Set(['equals', 'notEquals', 'in', 'notIn', 'set', 'notSet']);

function memberDataType(target: DrillTarget): string | undefined {
  if (target.kind === 'dimensions' || !target.type) {
    // Meta and queries treat a switch dimension as a string
    return target.type === 'switch' ? 'string' : target.type;
  }
  return CubeSymbols.toMemberDataType(target.type);
}

// As in `query.ts`, `null` matches unset values
function isFilterValue(value: unknown): boolean {
  return value === null || typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean';
}

function checkOperator(target: DrillTarget, operator: string, values: unknown, what: string) {
  const type = memberDataType(target);
  const fits = ANY_TYPE_OPERATORS.has(operator) ||
    (DATE_OPERATORS.has(operator) && type === 'time') ||
    (STRING_OPERATORS.has(operator) && type === 'string') ||
    (COMPARISON_OPERATORS.has(operator) && (type === 'number' || type === 'time'));
  if (!fits) {
    const known = ANY_TYPE_OPERATORS.has(operator) || DATE_OPERATORS.has(operator) ||
      STRING_OPERATORS.has(operator) || COMPARISON_OPERATORS.has(operator);
    throw new UserError(known
      ? `${what}: operator '${operator}' doesn't fit '${target.name}' of type ${type}`
      : `${what}: unknown filter operator '${operator}'`);
  }
  if (operator !== 'set' && operator !== 'notSet' && !(Array.isArray(values) && values.length)) {
    throw new UserError(`${what}: operator '${operator}' on '${target.name}' needs values`);
  }
  if (Array.isArray(values) && !values.every(isFilterValue)) {
    throw new UserError(`${what}: values of '${target.name}' must be strings, numbers, booleans or null`);
  }
}

export type DrillNameResolver = (name: string, allowSets: boolean) => DrillTarget[];

function expandSet<T>(
  model: DrillQueryModel,
  cubeName: string,
  setName: string,
  stack: string[],
  resolveMember: (name: string, stack: string[]) => T[]
): T[] | undefined {
  const set = model.memberSets(cubeName).find(s => s.name === setName);
  if (!set) {
    return undefined;
  }
  const id = `${cubeName}.${setName}`;
  if (stack.includes(id)) {
    throw new UserError(`Member set '${id}' includes itself: ${[...stack, id].join(' -> ')}`);
  }
  return names(set.members, model, `Member set '${id}' members`)
    .flatMap(name => resolveMember(name, [...stack, id]));
}

type JoinStep = { from: string; segment: string; aliased: boolean };

type CubeTarget = { steps: JoinStep[]; cube: string; leaf: string; kind: 'dimensions' | 'measures'; type?: string };

function resolveCubeSteps(
  model: DrillQueryModel,
  cubeName: string,
  name: string,
  allowSets: boolean,
  stack: string[]
): CubeTarget[] {
  let parts = name.split('.');
  // The name of a cube it extends names this cube too, as in the extended cube's own drill queries
  if (parts.length > 1 && (parts[0] === 'CUBE' || parts[0] === cubeName || model.ancestors(cubeName).includes(parts[0]))) {
    parts = parts.slice(1);
  }

  let current = cubeName;
  const steps: JoinStep[] = [];

  for (const segment of parts.slice(0, -1)) {
    const target = model.joinTarget(current, segment);
    if (!target) {
      if (model.isView(segment)) {
        throw new UserError(`'${name}' names view '${segment}': a cube drill query can only name members of its cube and of the cubes it joins`);
      }
      throw new UserError(`'${name}' can't be reached by joins: cube '${current}' has no join '${segment}'`);
    }
    steps.push({ from: current, segment, aliased: target.aliased });
    current = target.cube;
  }

  const leaf = parts[parts.length - 1];
  const member = model.member(current, leaf);

  if (member) {
    if (member.kind === 'segments') {
      throw new UserError(`'${name}' is a segment: drill queries name dimensions and measures`);
    }
    return [{ steps, cube: current, leaf, kind: member.kind, type: member.type }];
  }

  if (allowSets) {
    const expanded = expandSet(
      model,
      current,
      leaf,
      stack,
      (setMember, setStack) => resolveCubeSteps(model, current, setMember, true, setStack)
    );
    if (expanded) {
      return expanded.map(t => ({ ...t, steps: [...steps, ...t.steps] }));
    }
  }

  throw new UserError(`'${name}' is not a ${allowSets ? 'member or member set' : 'member'} of cube '${current}'`);
}

function cubeDrillTarget({ steps, cube, leaf, kind, type }: CubeTarget): DrillTarget {
  // Through a join alias the query format names the member from the cube that
  // declares the alias, as `orders.customer.city`
  const firstAlias = steps.findIndex(s => s.aliased);
  const name = firstAlias < 0
    ? `${cube}.${leaf}`
    : [steps[firstAlias].from, ...steps.slice(firstAlias).map(s => s.segment), leaf].join('.');
  return {
    key: [...steps.map(s => s.segment), leaf].join('.'),
    name,
    kind,
    type,
    owner: cube,
    member: leaf,
    ...(firstAlias >= 0 ? { aliased: true } : {}),
  };
}

/**
 * Resolves a name in a cube drill query or a cube member set: a member or
 * member set of the cube, or a join path from the cube to one.
 */
export function resolveCubeName(
  model: DrillQueryModel,
  cubeName: string,
  name: string,
  allowSets = true,
  stack: string[] = []
): DrillTarget[] {
  return resolveCubeSteps(model, cubeName, name, allowSets, stack).map(cubeDrillTarget);
}

/**
 * Resolves a name in a view drill query or a view member set: a member or
 * member set of the view, `<view or cube>.<member or member set>`, or an alias
 * path from a cube, as in a query.
 */
export function resolveViewName(
  model: DrillQueryModel,
  viewName: string,
  name: string,
  allowSets = true,
  stack: string[] = []
): DrillTarget[] {
  let parts = name.split('.');
  if (parts.length > 1 && parts[0] === 'CUBE') {
    parts = parts.slice(1);
  }

  const owner = parts.length >= 2 ? parts[0] : viewName;
  const ownerIsView = model.isView(owner);

  if (ownerIsView === undefined) {
    throw new UserError(`'${name}' names '${owner}', which is neither a view nor a cube`);
  }
  if (parts.length > 2 && ownerIsView) {
    throw new UserError(`'${name}' must be a member of this view or '<view or cube>.<member>'`);
  }

  if (!ownerIsView) {
    return resolveCubeName(model, owner, parts.slice(1).join('.'), allowSets, stack).map(t => {
      // A view names a cube member bare and lets the query pick the joins, so
      // only an alias path pins the join path a name goes through
      if (t.key.includes('.') && !t.aliased) {
        throw new UserError(
          `'${name}' reaches '${t.key}' through a join path of cube '${owner}': name the member '${t.name}', a view member, or a path through a join alias instead`
        );
      }
      return { ...t, key: t.name };
    });
  }

  const leaf = parts[parts.length - 1];
  const member = model.member(owner, leaf);
  if (member) {
    if (member.kind === 'segments') {
      throw new UserError(`'${name}' is a segment: drill queries name dimensions and measures`);
    }
    const qualified = `${owner}.${leaf}`;
    return [{ key: qualified, name: qualified, kind: member.kind, type: member.type, owner, member: leaf }];
  }

  if (allowSets) {
    const expanded = expandSet(
      model,
      owner,
      leaf,
      stack,
      (setMember, setStack) => resolveViewName(model, owner, setMember, true, setStack)
    );
    if (expanded) {
      return expanded;
    }
  }

  throw new UserError(`'${name}' is not a ${allowSets ? 'member or member set' : 'member'} of view '${owner}'`);
}

function uniqueByKey(targets: DrillTarget[]): DrillTarget[] {
  const seen = new Set<string>();
  return targets.filter(t => {
    if (seen.has(t.key)) {
      return false;
    }
    seen.add(t.key);
    return true;
  });
}

/**
 * Evaluates a drill query as written in the model and resolves its names.
 * Throws a `UserError` naming the first problem.
 */
export function resolveDrillQuery(
  model: DrillQueryModel,
  definition: any,
  resolve: DrillNameResolver
): ResolvedDrillQuery {
  const what = `Drill query '${definition?.name}'`;

  if (definition.limit !== undefined && !(Number.isInteger(definition.limit) && definition.limit > 0)) {
    throw new UserError(`${what} limit must be a positive integer, found ${definition.limit}`);
  }

  const members = uniqueByKey(names(definition.members, model, `${what} members`).flatMap(name => resolve(name, true)));
  if (!members.length) {
    throw new UserError(`${what} has no members`);
  }
  const byName = new Map<string, string>();

  for (const member of members) {
    const other = byName.get(member.name);
    if (other) {
      throw new UserError(
        `${what} names '${member.name}' twice, as '${other}' and '${member.key}': a join path without ` +
        'an alias names the member of the cube it reaches, so join that cube through join aliases instead'
      );
    }
    byName.set(member.name, member.key);
  }

  const memberKeys = new Set(members.map(m => m.key));
  const single = (name: string) => {
    const [target] = resolve(name, false);
    return target;
  };

  const order = rawOrder(evaluate(definition.order, model), `${what} order`)
    .map(([name, direction]): [DrillTarget, DrillQueryOrderDirection] => {
      const target = single(name);
      if (!memberKeys.has(target.key)) {
        throw new UserError(`${what} orders by '${name}', which is not in its members`);
      }
      return [target, direction as DrillQueryOrderDirection];
    });

  const resolveFilters = (filters: RawFilter[]): ResolvedFilter[] => filters.map((filter): ResolvedFilter => {
    if ('and' in filter) {
      return { and: resolveFilters(filter.and) };
    }
    if ('or' in filter) {
      return { or: resolveFilters(filter.or) };
    }
    const target = single(filter.member);
    checkOperator(target, filter.operator, filter.values, `${what} filter`);
    return { ...filter, member: target };
  });

  const filtersValue = evaluate(definition.filters, model);
  const filters = filtersValue === undefined || filtersValue === null
    ? []
    : resolveFilters(rawFilters(filtersValue, model, `${what} filters`));

  return {
    name: definition.name,
    ...(definition.title !== undefined ? { title: definition.title } : {}),
    ...(definition.description !== undefined ? { description: definition.description } : {}),
    ...(definition.icon !== undefined ? { icon: definition.icon } : {}),
    ...(definition.limit !== undefined ? { limit: definition.limit } : {}),
    members,
    order,
    filters,
  };
}

/** Every member a drill query names, its filters' members included */
export function drillQueryTargets(query: ResolvedDrillQuery): DrillTarget[] {
  const fromFilters = (filters: ResolvedFilter[]): DrillTarget[] => filters.flatMap(f => {
    if ('and' in f) {
      return fromFilters(f.and);
    }
    if ('or' in f) {
      return fromFilters(f.or);
    }
    return [f.member];
  });
  return [...query.members, ...query.order.map(([t]) => t), ...fromFilters(query.filters)];
}

/**
 * Renames members with `targetName`, dropping those it can't name. Drops the drill query
 * when a filter member, or an `order` member while it has a `limit`, or every member is gone.
 */
export function mapDrillQuery(
  query: ResolvedDrillQuery,
  targetName: (target: DrillTarget) => string | undefined
): ResolvedDrillQuery | undefined {
  const rename = (target: DrillTarget): DrillTarget | undefined => {
    const name = targetName(target);
    if (name === undefined) {
      return undefined;
    }
    const [owner, member] = name.split('.');
    return { key: name, name, kind: target.kind, type: target.type, owner, member };
  };

  const members = uniqueByKey(query.members.map(rename).filter((t): t is DrillTarget => !!t));
  if (!members.length) {
    return undefined;
  }

  const order: Array<[DrillTarget, DrillQueryOrderDirection]> = [];

  for (const [target, direction] of query.order) {
    const renamed = rename(target);
    if (renamed) {
      order.push([renamed, direction]);
    } else if (query.limit !== undefined) {
      return undefined;
    }
  }

  let missing = false;
  const mapFilters = (filters: ResolvedFilter[]): ResolvedFilter[] => filters.map((f): ResolvedFilter => {
    if ('and' in f) {
      return { and: mapFilters(f.and) };
    }
    if ('or' in f) {
      return { or: mapFilters(f.or) };
    }
    const renamed = rename(f.member);
    if (!renamed) {
      missing = true;
      return f;
    }
    return { ...f, member: renamed };
  });
  const filters = mapFilters(query.filters);

  return missing ? undefined : { ...query, members, order, filters };
}

/** The drill queries a view measure offers: inherited ones, each replaced by an own one of the same name, then the other own ones */
export function mergeDrillQueries(inherited: ResolvedDrillQuery[], own: ResolvedDrillQuery[]): ResolvedDrillQuery[] {
  return [
    ...inherited.map(query => own.find(o => o.name === query.name) ?? query),
    ...own.filter(query => !inherited.some(i => i.name === query.name)),
  ];
}

/** The drill query as meta lists it */
export function drillQueryConfig(query: ResolvedDrillQuery, titleize: (name: string) => string): DrillQueryConfig {
  const membersGrouped = { dimensions: [] as string[], measures: [] as string[] };

  for (const member of query.members) {
    membersGrouped[member.kind].push(member.name);
  }

  const toConfigFilters = (filters: ResolvedFilter[]): DrillQueryFilter[] => filters.map((f): DrillQueryFilter => {
    if ('and' in f) {
      return { and: toConfigFilters(f.and) };
    }
    if ('or' in f) {
      return { or: toConfigFilters(f.or) };
    }
    return { ...f, member: f.member.name };
  });

  return {
    name: query.name,
    title: query.title ?? titleize(query.name),
    ...(query.description !== undefined ? { description: query.description } : {}),
    ...(query.icon !== undefined ? { icon: query.icon } : {}),
    members: query.members.map(m => m.name),
    membersGrouped,
    ...(query.order.length ? { order: Object.fromEntries(query.order.map(([t, d]) => [t.name, d])) } : {}),
    ...(query.limit !== undefined ? { limit: query.limit } : {}),
    ...(query.filters.length ? { filters: toConfigFilters(query.filters) } : {}),
  };
}
