import R from 'ramda';
import moment from 'moment-timezone';

import {
  GraphQLResolveInfo,
  ArgumentNode,
  DirectiveNode,
  FieldNode,
  ValueNode,
  GraphQLSchema,
  DocumentNode,
  parse,
} from 'graphql';
import { LRUCache } from 'lru-cache';

import {
  objectType,
  enumType,
  extendType,
  list,
  inputObjectType,
  nonNull,
  arg,
  intArg,
  stringArg,
  booleanArg,
  makeSchema as nexusMakeSchema,
  asNexusMethod
} from 'nexus';
import { camelize } from 'inflection';
import {
  DateTimeResolver,
} from 'graphql-scalars';

import { QueryTypeEnum, MemberTypeEnum } from './types/enums';

const DateTimeScalar = asNexusMethod(DateTimeResolver, 'date');

const FloatFilter = inputObjectType({
  name: 'FloatFilter',
  definition(t) {
    t.float('equals');
    t.float('notEquals');
    t.list.float('in');
    t.list.float('notIn');
    t.boolean('set');
    t.float('gt');
    t.float('lt');
    t.float('gte');
    t.float('lte');
  }
});

const StringFilter = inputObjectType({
  name: 'StringFilter',
  definition(t) {
    t.string('equals');
    t.string('notEquals');
    t.list.string('in');
    t.list.string('notIn');
    t.list.string('contains');
    t.list.string('notContains');
    t.list.string('startsWith');
    t.list.string('notStartsWith');
    t.list.string('notContains');
    t.list.string('endsWith');
    t.list.string('notEndsWith');
    t.boolean('set');
  }
});

const DateTimeFilter = inputObjectType({
  name: 'DateTimeFilter',
  definition(t) {
    t.list.string('equals');
    t.list.string('notEquals');
    t.list.string('in');
    t.list.string('notIn');
    t.list.string('inDateRange');
    t.list.string('notInDateRange');
    t.string('beforeDate');
    t.string('beforeOrOnDate');
    t.string('afterDate');
    t.string('afterOrOnDate');
    t.boolean('set');
  }
});

const OrderBy = enumType({
  name: 'OrderBy',
  members: [
    'asc',
    'desc'
  ]
});

export const TimeDimension = objectType({
  name: 'TimeDimension',
  definition(t) {
    t.nonNull.field('value', {
      type: 'DateTime',
    });
    t.nonNull.field('second', {
      type: 'DateTime',
    });
    t.nonNull.field('minute', {
      type: 'DateTime',
    });
    t.nonNull.field('hour', {
      type: 'DateTime',
    });
    t.nonNull.field('day', {
      type: 'DateTime',
    });
    t.nonNull.field('week', {
      type: 'DateTime',
    });
    t.nonNull.field('month', {
      type: 'DateTime',
    });
    t.nonNull.field('quarter', {
      type: 'DateTime'
    });
    t.nonNull.field('year', {
      type: 'DateTime',
    });
  },
});

function mapType(type: string, isInputType?: boolean) {
  switch (type) {
    case 'time':
      return isInputType ? 'DateTime' : 'TimeDimension';
    case 'string':
      return 'String';
    case 'number':
      return 'Float';
    default:
      return 'String';
  }
}

function mapWhereOperator(operator: string, value: any) {
  switch (operator) {
    case 'in':
      return 'equals';
    case 'notIn':
      return 'notEquals';
    case 'set':
      return (value === true) ? 'set' : 'notSet';
    default:
      return operator;
  }
}

function mapWhereValue(operator: string, value: any): undefined | string[] {
  const values = Array.isArray(value) ? value.map(v => v.toString()) : [value.toString()];

  return operator === 'set' ? undefined : values;
}

/**
 * A time dimension takes a relative date range, such as `last week`, as a string. In a filter it's
 * the only element of `values`.
 */
function valuesToDateRange(values: string[]): string | string[] {
  return values.length === 1 && !/^\d\d\d\d-\d\d-\d\d/.test(values[0]) ? values[0] : values;
}

function safeName(name: string) {
  return name.split('.').slice(1).join('');
}

function objectName(name: string) {
  return camelize(name, false);
}

function capitalize(name: string) {
  return `${name[0].toUpperCase()}${name.slice(1)}`;
}

function unCapitalize(name: string) {
  return `${name[0].toLowerCase()}${name.slice(1)}`;
}

function applyDirectives(
  directives: readonly DirectiveNode[] | undefined,
  values: Record<string, any>
) {
  if (directives === undefined || directives.length === 0) {
    return true;
  }

  return directives.reduce((result, directive) => {
    directive.arguments?.forEach((argument: ArgumentNode) => {
      if (argument.name.value === 'if') {
        const condition = argument.value.kind === 'Variable'
          ? values[argument.value.name.value]
          : argument.value.kind === 'BooleanValue' && argument.value.value;
        if (
          (directive.name.value === 'include' && !condition) ||
          (directive.name.value === 'skip' && condition)
        ) {
          result = false;
        }
      }
    });
    return result;
  }, true);
}

function getFieldNodeChildren(node: FieldNode, infos: GraphQLResolveInfo) {
  return (node.selectionSet?.selections.filter((childNode) => (
    childNode.kind === 'Field' &&
    childNode.name.value !== '__typename' &&
    applyDirectives(childNode.directives, infos.variableValues)
  )) || []) as FieldNode[];
}

/**
 * Cubes whose every member is left out by a directive. No member of theirs is in the result, but
 * `Result` needs an object for each. Members in a fragment are never queried, so a cube with one
 * doesn't count: an object of nulls would hide that they're missing.
 */
function getCubesWithoutMembers(infos: GraphQLResolveInfo): string[] {
  return getFieldNodeChildren(infos.fieldNodes[0], infos)
    .filter((cubeNode) => (
      getFieldNodeChildren(cubeNode, infos).length === 0 &&
      cubeNode.selectionSet?.selections.every(({ kind }) => kind === 'Field')
    ))
    .map((cubeNode) => cubeNode.name.value);
}

function parseArgumentValue(value: ValueNode, variables?: Record<string, any>) {
  switch (value.kind) {
    case 'BooleanValue':
    case 'IntValue':
    case 'StringValue':
    case 'FloatValue':
    case 'EnumValue':
      return value.value;
    case 'ListValue':
      return value.values.map(v => parseArgumentValue(v, variables));
    case 'ObjectValue':
      return value.fields.reduce((obj, v) => ({
        ...obj,
        [v.name.value]: parseArgumentValue(v.value, variables),
      }), {});
    case 'Variable':
      if (variables?.[value.name.value] === undefined) {
        throw new Error(`Variable "${value.name.value}" is not defined`);
      }

      return variables[value.name.value];
    default:
      return undefined;
  }
}

function getArgumentValue(node: FieldNode, argName: string, variables: Record<string, any> = {}) {
  const argument = node.arguments?.find(a => a.name.value === argName)?.value;

  if (argument?.kind === 'Variable') {
    const varValue = variables[argument.name.value];
    if (varValue === undefined) {
      throw new Error(`Variable "${argument.name.value}" is not defined`);
    }
    return variables[argument.name.value];
  }

  return argument ? parseArgumentValue(argument, variables) : argument;
}

function getMemberType(metaConfig: any, cubeName: string, memberName: string) {
  const cubeConfig = metaConfig.find(cube => (cube.config.name === cubeName) || cube.config.name === capitalize(cubeName));
  if (!cubeConfig) {
    return undefined;
  }

  return [MemberTypeEnum.MEASURES, MemberTypeEnum.DIMENSIONS].find((memberType) => (cubeConfig.config[memberType]
    .findIndex(entry => entry.name === `${cubeName}.${memberName}` || entry.name === `${capitalize(cubeName)}.${memberName}`) !== -1
  ));
}

function whereArgToQueryFilters(
  whereArg: Record<string, any>,
  prefix?: string,
  metaConfig: any[] = []
) {
  const queryFilters: any[] = [];

  Object.keys(whereArg).forEach((key) => {
    const cubeExists = metaConfig.find((cube) => cube.config.name === key);
    const normalizedKey = cubeExists ? key : capitalize(key);

    if (['OR', 'AND'].includes(key)) {
      // GraphQL takes a single value where the schema has a list. graphql-js makes it a list in the
      // `where` of `cube`, but the `where` of a cube is parsed from the query text.
      const conditions = Array.isArray(whereArg[key]) ? whereArg[key] : [whereArg[key]];

      queryFilters.push({
        [key.toLowerCase()]: conditions.reduce(
          (filters, whereBooleanArg) => {
            const objectFilters = whereArgToQueryFilters(whereBooleanArg, prefix, metaConfig);

            // Conditions of one object match together, so OR takes them as one group.
            return key === 'OR' && objectFilters.length > 1
              ? [...filters, { and: objectFilters }]
              : [...filters, ...objectFilters];
          },
          []
        ),
      });
    } else if (whereArg[key].OR || whereArg[key].AND) {
      // users: {
      //   OR: [
      //     { name: { equals: "Alex" } }
      //     { country: { equals: "US" } }
      //   ]
      //   age: { equals: 28 } # <-- will require AND
      // }
      if (Object.keys(whereArg[key]).length > 1) {
        queryFilters.push(
          ...whereArgToQueryFilters(
            {
              AND: Object.entries(whereArg[key]).reduce<any>(
                (memo, [k, v]) => [...memo, { [k]: v }],
                []
              ),
            },
            normalizedKey,
            metaConfig
          )
        );
      } else {
        const res = whereArgToQueryFilters(whereArg[key], normalizedKey, metaConfig);

        queryFilters.push(...res);
      }
    } else if (prefix) {
      // handle a subfilter
      // { country: { in: ["US"] }
      Object.entries(whereArg[key]).forEach(([operator, value]) => {
        queryFilters.push({
          member: `${prefix}.${key}`,
          operator: mapWhereOperator(operator, value),
          ...(mapWhereValue(operator, value) && {
            values: mapWhereValue(operator, value),
          }),
        });
      });
    } else {
      Object.entries<any>(whereArg[key]).forEach(([member, filters]) => {
        Object.entries(filters).forEach(([operator, value]) => {
          queryFilters.push({
            member: prefix
              ? `${prefix}.${key}`
              : `${normalizedKey}.${member}`,
            operator: mapWhereOperator(operator, value),
            ...(mapWhereValue(operator, value) && {
              values: mapWhereValue(operator, value),
            }),
          });
        });
      });
    }
  });

  return queryFilters;
}

function parseDates(result: any) {
  const { timezone } = result.query;

  const dateKeys = Object.entries<any>({
    ...result.annotation.measures,
    ...result.annotation.dimensions,
    ...result.annotation.timeDimensions,
  }).reduce((res, [key, value]) => (value.type === 'time' ? [...res, key] : res), [] as any);

  result.data.forEach(row => {
    Object.keys(row).forEach(key => {
      if (dateKeys.includes(key)) {
        row[key] = moment.tz(row[key], timezone).toISOString();
      }
      return row;
    });
  });
}

export function getJsonQuery(metaConfig: any, args: Record<string, any>, infos: GraphQLResolveInfo) {
  const { where, limit, offset, timezone, orderBy, ungrouped, cache } = args;

  const measures: string[] = [];
  const dimensions: string[] = [];
  const timeDimensions: any[] = [];
  let filters: any[] = [];
  const order: [string, 'asc' | 'desc'][] = [];

  if (where) {
    filters = whereArgToQueryFilters(where, undefined, metaConfig);
  }

  if (orderBy) {
    Object.entries<any>(orderBy).forEach(([cubeName, members]) => {
      Object.entries<any>(members).forEach(([member, value]) => {
        order.push([`${capitalize(cubeName)}.${member}`, value]);
      });
    });
  }

  getFieldNodeChildren(infos.fieldNodes[0], infos).forEach(cubeNode => {
    const cubeExists = metaConfig.find((cube) => cube.config.name === cubeNode.name.value);

    const cubeName = cubeExists ? (cubeNode.name.value) : capitalize(cubeNode.name.value);
    const orderByArg = getArgumentValue(cubeNode, 'orderBy', infos.variableValues);
    // todo: throw if both RootOrderByInput and [Cube]OrderByInput provided
    if (orderByArg) {
      Object.keys(orderByArg).forEach(key => {
        order.push([`${cubeName}.${key}`, orderByArg[key]]);
      });
    }

    const whereArg = getArgumentValue(cubeNode, 'where', infos.variableValues);
    if (whereArg) {
      filters = whereArgToQueryFilters(whereArg, cubeName).concat(filters);
    }

    getFieldNodeChildren(cubeNode, infos).forEach(memberNode => {
      const memberName = memberNode.name.value;
      const memberType = getMemberType(metaConfig, cubeName, memberName);
      const key = `${cubeName}.${memberName}`;

      if (memberType === MemberTypeEnum.MEASURES) {
        measures.push(key);
      } else if (memberType === MemberTypeEnum.DIMENSIONS) {
        const granularityNodes = getFieldNodeChildren(memberNode, infos);
        if (granularityNodes.length > 0) {
          granularityNodes.forEach(granularityNode => {
            const granularityName = granularityNode.name.value;
            if (granularityName === 'value') {
              dimensions.push(key);
            } else {
              timeDimensions.push({
                dimension: key,
                granularity: granularityName,
              });
            }
          });
        } else {
          dimensions.push(`${cubeName}.${memberName}`);
        }
      }
    });
  });

  // Push down inDateRange filters to time dimensions to leverage pre-aggregations. This needs the
  // members of every cube: a range no selected time dimension takes gets an entry of its own.
  // A measure can't be a time dimension, so its range stays a filter.
  const isMeasure = (member: string) => {
    const [cubeName, memberName] = member.split('.');
    return getMemberType(metaConfig, cubeName, memberName) === MemberTypeEnum.MEASURES;
  };
  const dateRanges = new Map<string, string | string[]>();
  filters = filters.filter((f) => {
    if (f.operator === 'inDateRange' && !dateRanges.has(f.member) && !isMeasure(f.member)) {
      dateRanges.set(f.member, valuesToDateRange(f.values));
      return false;
    }

    return true;
  });

  dateRanges.forEach((dateRange, dimension) => {
    const selected = timeDimensions.filter((td) => td.dimension === dimension);
    if (selected.length) {
      selected.forEach((td) => { td.dateRange = dateRange; });
    } else {
      timeDimensions.push({ dimension, dateRange });
    }
  });

  return {
    ...(measures.length && { measures }),
    ...(dimensions.length && { dimensions }),
    ...(timeDimensions.length && { timeDimensions }),
    ...(Object.keys(order).length && { order }),
    ...(limit != null && { limit }),
    ...(offset != null && { offset }),
    ...(timezone && { timezone }),
    ...(filters.length && { filters }),
    ...(cache && { cache }),
    ...(ungrouped && { ungrouped }),
  };
}

// A location-free AST takes about 45 bytes of heap per character of a typical query,
// but up to about 157 for the densest one (`a{a}a{a}...`). Sizing by the worst case
// keeps `maxSize` a real bound on retained heap.
const PARSED_DOCUMENT_BYTES_PER_CHAR = 160;

const parsedDocuments = new LRUCache<string, DocumentNode>({
  max: 1000,
  maxSize: 32 * 1024 * 1024,
  maxEntrySize: 2 * 1024 * 1024,
  sizeCalculation: (_document, query) => (query.length * PARSED_DOCUMENT_BYTES_PER_CHAR) || 1,
  ttl: 60 * 60 * 1000,
  updateAgeOnGet: true,
});

export function parseDocument(query: string): DocumentNode {
  const cached = parsedDocuments.get(query);
  if (cached) {
    return cached;
  }

  const document = parse(query, { noLocation: true });
  parsedDocuments.set(query, document);

  return document;
}

export function getJsonQueryFromGraphQLQuery(
  query: string | readonly string[],
  metaConfig: any,
  variableValues: Record<string, any> = {}
) {
  // `graphql-tag`, which parsed this before, also took the query wrapped in an array.
  const ast = parseDocument(typeof query === 'string' ? query : query[0]);

  const operation: any = ast.definitions.find(
    ({ kind }) => kind === 'OperationDefinition'
  );

  const fieldNodes = operation?.selectionSet.selections;

  let args = {};

  for (const argument of fieldNodes[0].arguments) {
    args = { ...args, [argument.name.value]: parseArgumentValue(argument.value, variableValues) };
  }

  const resolveInfo: any = {
    fieldName: fieldNodes[0]?.name.value || '',
    fieldNodes,
    rootValue: {},
    operation,
    variableValues,
    fragments: {},
  };

  return getJsonQuery(metaConfig, args, resolveInfo);
}

const NO_CUBES_REASON = 'The data model has no cubes or views.';
const NO_VISIBLE_MEMBERS_REASON =
  'No cubes or views have members visible to you. Check the data model and the access policies that apply to your security context.';

export function makeSchema(metaConfig: any): GraphQLSchema {
  const types: any[] = [
    DateTimeScalar,
    FloatFilter,
    StringFilter,
    DateTimeFilter,
    OrderBy,
    TimeDimension
  ];

  function hasMembers(cube: any) {
    if (cube.public === false) {
      return false;
    }

    return ([...cube.config.measures, ...cube.config.dimensions].filter((member) => member.isVisible)).length > 0;
  }

  // `Result` and `RootOrderByInput` would have no fields, which fails schema validation and
  // turns every request into a 500. `Query` still needs a field, so it carries the reason.
  if (!metaConfig.some(hasMembers)) {
    const reason = metaConfig.length === 0 ? NO_CUBES_REASON : NO_VISIBLE_MEMBERS_REASON;

    types.push(extendType({
      type: 'Query',
      definition(t) {
        t.nonNull.string('no_queries_available', {
          description: reason,
          resolve: () => reason,
        });
      }
    }));

    return nexusMakeSchema({ types });
  }

  metaConfig.forEach(cube => {
    if (hasMembers(cube)) {
      types.push(objectType({
        name: `${objectName(cube.config.name)}Members`,
        definition(t) {
          cube.config.measures.forEach(measure => {
            if (measure.isVisible) {
              t.field(safeName(measure.name), {
                type: mapType(measure.type),
                description: measure.description
              });
            }
          });
          cube.config.dimensions.forEach(dimension => {
            if (dimension.isVisible) {
              t.field(safeName(dimension.name), {
                type: mapType(dimension.type),
                description: dimension.description
              });
            }
          });
        }
      }));

      types.push(inputObjectType({
        name: `${objectName(cube.config.name)}WhereInput`,
        definition(t) {
          t.field('AND', { type: list(nonNull(`${objectName(cube.config.name)}WhereInput`)) });
          t.field('OR', { type: list(nonNull(`${objectName(cube.config.name)}WhereInput`)) });
          cube.config.measures.forEach(measure => {
            if (measure.isVisible) {
              t.field(safeName(measure.name), {
                type: `${mapType(measure.type, true)}Filter`,
              });
            }
          });
          cube.config.dimensions.forEach(dimension => {
            if (dimension.isVisible) {
              t.field(safeName(dimension.name), {
                type: `${mapType(dimension.type, true)}Filter`,
              });
            }
          });
        }
      }));

      types.push(inputObjectType({
        name: `${objectName(cube.config.name)}OrderByInput`,
        definition(t) {
          cube.config.measures.forEach(measure => {
            if (measure.isVisible) {
              t.field(safeName(measure.name), {
                type: 'OrderBy',
              });
            }
          });
          cube.config.dimensions.forEach(dimension => {
            if (dimension.isVisible) {
              t.field(safeName(dimension.name), {
                type: 'OrderBy',
              });
            }
          });
        }
      }));
    }
  });

  types.push(inputObjectType({
    name: 'RootWhereInput',
    definition(t) {
      t.field('AND', { type: list(nonNull('RootWhereInput')) });
      t.field('OR', { type: list(nonNull('RootWhereInput')) });
      metaConfig.forEach(cube => {
        if (hasMembers(cube)) {
          t.field(unCapitalize(cube.config.name), {
            type: `${objectName(cube.config.name)}WhereInput`
          });
        }
      });
    }
  }));

  types.push(inputObjectType({
    name: 'RootOrderByInput',
    definition(t) {
      metaConfig.forEach(cube => {
        if (hasMembers(cube)) {
          t.field(unCapitalize(cube.config.name), {
            type: `${objectName(cube.config.name)}OrderByInput`
          });
        }
      });
    }
  }));

  types.push(objectType({
    name: 'Result',
    definition(t) {
      metaConfig.forEach(cube => {
        if (hasMembers(cube)) {
          t.nonNull.field(unCapitalize(cube.config.name), {
            type: `${objectName(cube.config.name)}Members`,
            args: {
              where: arg({
                type: `${objectName(cube.config.name)}WhereInput`
              }),
              orderBy: arg({
                type: `${objectName(cube.config.name)}OrderByInput`
              }),
            }
          });
        }
      });
    }
  }));

  types.push(extendType({
    type: 'Query',
    definition(t) {
      t.nonNull.field('cube', {
        type: list(nonNull('Result')),
        args: {
          where: arg({
            type: 'RootWhereInput'
          }),
          limit: intArg(),
          offset: intArg(),
          timezone: stringArg(),
          cache: stringArg(),
          ungrouped: booleanArg(),
          orderBy: arg({
            type: 'RootOrderByInput'
          }),
        },
        resolve: async (_, args, { req, res, apiGateway }, info) => {
          const query = getJsonQuery(metaConfig, args, info);

          const results = await new Promise<any>((resolve, reject) => {
            apiGateway.load({
              query,
              queryType: QueryTypeEnum.REGULAR_QUERY,
              ...(query.cache ? { cache: query.cache } : {}),
              context: req.context,
              res: async (message) => {
                if (message.error) {
                  reject(new Error(message.error));
                }
                if (message.isWrapper) {
                  // TODO: Avoid JSON-encode-decode here
                  const resMsg = new TextDecoder().decode(await message.getFinalResult());
                  resolve(JSON.parse(resMsg));
                } else {
                  resolve(message);
                }
              },
              apiType: 'graphql',
            }).catch(reject);
          });

          // TODO: Move postprocessing to native?
          parseDates(results);

          res.extensions = {
            annotation: results.annotation,
            lastRefreshTime: results.lastRefreshTime,
            usedPreAggregations: results.usedPreAggregations,
          };

          const emptyCubes = Object.fromEntries(
            getCubesWithoutMembers(info).map((cubeName) => [cubeName, {}])
          );

          return results.data.map(entry => R.toPairs(entry)
            .reduce((accum, pair) => {
              let path = pair[0].split('.');
              path[0] = unCapitalize(path[0]);

              if (results.annotation.dimensions[pair[0]]?.type === 'time') {
                path = [...path, 'value'];
              }

              return (results.annotation.timeDimensions[pair[0]] && path.length !== 3)
                ? accum : R.set(R.lensPath(path), pair[1], accum);
            }, emptyCubes));
        }
      });
    }
  }));

  return nexusMakeSchema({ types });
}
