import { escapeIdentifierSparkSql } from '@cubejs-backend/shared';
import { BaseFilter, BaseQuery } from '@cubejs-backend/schema-compiler';

const GRANULARITY_TO_INTERVAL = {
  day: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-MM-dd''T''00:00:00.000')`,
  week: (date: string) => `FORMAT_TIMESTAMP(PARSE_TIMESTAMP(FORMAT_TIMESTAMP(${date}, 'YYYY-ww'), 'YYYY-ww'), 'yyyy-MM-dd''T''00:00:00.000')`,
  hour: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-MM-dd''T''HH:00:00.000')`,
  minute: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-MM-dd''T''HH:mm:00.000')`,
  second: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-MM-dd''T''HH:mm:ss.000')`,
  month: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-MM-01''T''00:00:00.000')`,
  quarter: (date: string) => `FORMAT_TIMESTAMP(PARSE_TIMESTAMP(FORMAT_TIMESTAMP(${date}, 'YYYY-qq'), 'YYYY-qq'), 'yyyy-MM-dd''T''00:00:00.000')`,
  year: (date: string) => `FORMAT_TIMESTAMP(${date}, 'yyyy-01-01''T''00:00:00.000')`
};

class KsqlFilter extends BaseFilter {
  // eslint-disable-next-line no-use-before-define
  public constructor(query: KsqlQuery, filter: any) {
    super(query, filter);
  }

  public likeIgnoreCase(column: string, not: boolean, param: any, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `${column}${not ? ' NOT' : ''} ILIKE CONCAT('${p}', ${this.allocateParam(param)}, '${s}')`;
  }
}

type Granularity = 'year' | 'quarter' | 'month' | 'week' | 'day' | 'hour' | 'minute' | 'second';

export class KsqlQuery extends BaseQuery {
  public newFilter(filter: any) {
    return new KsqlFilter(this, filter);
  }

  public convertTz(field: string) {
    return `CONVERT_TZ(${field}, 'UTC', '${this.timezone}')`;
  }

  public timeStampParam() {
    return 'PARSE_TIMESTAMP(?, \'yyyy-MM-dd\'\'T\'\'HH:mm:ss.SSSX\', \'UTC\')';
  }

  public timeStampCast(value: string) {
    return `CAST(${value} as TIMESTAMP)`;
  }

  public dateTimeCast(value: string) {
    return `CAST(${value} AS TIMESTAMP)`;
  }

  public timeGroupedColumn(granularity: Granularity, dimension: string) {
    return `PARSE_TIMESTAMP(${GRANULARITY_TO_INTERVAL[granularity](dimension)}, 'yyyy-MM-dd''T''HH:mm:ss.SSS', 'UTC')`;
  }

  public escapeColumnName(name: string) {
    return escapeIdentifierSparkSql(name);
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    // ksqlDB quotes identifiers with backticks, not double quotes.
    templates.quotes = {
      identifiers: '`',
      escape: '``',
    };
    // ksqlDB has no `||` string operator — concatenation and LIKE-pattern
    // wildcards must use CONCAT (mirrors concatStringsSql / KsqlFilter).
    templates.expressions.concat_strings = 'CONCAT({{ strings | join(\', \') }})';
    // Timestamp constants arrive as ISO-8601 UTC strings ('2021-01-01T00:00:00.000Z').
    // ksqlDB silently returns NULL when casting strings with a trailing 'Z'
    // (confluentinc/ksql#9094), so the markers are stripped and the UTC zone is passed
    // to PARSE_TIMESTAMP explicitly. The base template renders the value bare, which
    // is invalid syntax
    templates.expressions.timestamp_literal = 'PARSE_TIMESTAMP(\'{{ value | replace("T", " ") | replace("Z", "") }}\', \'yyyy-MM-dd HH:mm:ss.SSS\', \'UTC\')';
    templates.filters.like_pattern =
      '{% if start_wild or end_wild %}CONCAT(' +
      '{% if start_wild %}\'%\', {% endif %}{{ value }}{% if end_wild %}, \'%\'{% endif %})' +
      '{% else %}{{ value }}{% endif %}';
    // ksqlDB does not support positional GROUP BY — group by the full
    // expressions instead of column ordinals.
    templates.statements.group_by_exprs = '{{ group_by | map(attribute=\'expr\') | join(\', \') }}';
    delete templates.functions.WIDTH_BUCKET;
    // ksqlDB has no VAR_* aggregates and names its only standard deviation STDDEV_SAMPLE
    delete templates.functions.STDDEV_SAMP;
    delete templates.functions.STDDEV_POP;
    delete templates.functions.VAR_SAMP;
    delete templates.functions.VAR_POP;
    // ksqlDB has no set operations, so the SQL API leaves them to post processing here.
    delete templates.statements.union;

    return templates;
  }

  public castToString(sql: string) {
    return `CAST(${sql} as varchar(255))`;
  }

  public concatStringsSql(strings: string[]) {
    return `CONCAT(${strings.join(', ')})`;
  }

  public unixTimestampSql() {
    return 'UNIX_TIMESTAMP()';
  }

  public preAggregationLoadSql(cube: string, preAggregation: any, tableName: string) {
    const sqlAndParams = this.preAggregationSql(cube, preAggregation);
    return [`CREATE TABLE ${this.escapeColumnName(tableName)} WITH (KEY_FORMAT='JSON') ${this.asSyntaxTable} ${sqlAndParams[0]}`, sqlAndParams[1]];
  }

  public groupByClause() {
    if (this.ungrouped) {
      return '';
    }
    const dimensionsForSelect: any[] = this.dimensionsForSelect();
    const dimensionColumns = dimensionsForSelect.map(s => s.selectColumns() && s.dimensionSql())
      .reduce((a, b) => a.concat(b), [])
      .filter((s: any) => !!s);
    return dimensionColumns.length ? ` GROUP BY ${dimensionColumns.join(', ')}` : '';
  }

  public partitionInvalidateKeyQueries(_cube: string, _preAggregation: any) {
    return [];
  }

  public preAggregationStartEndQueries(cube: string, preAggregation: any) {
    if (preAggregation.partitionGranularity) {
      if (!preAggregation.refreshRangeStart) {
        throw new Error('Pre aggregation schema for kSql source with partition granularity must contains buildRangeStart parameter');
      }
      if (!preAggregation.refreshRangeEnd) {
        throw new Error('Pre aggregation schema for kSql source with partition granularity must contains buildRangeEnd parameter');
      }
    }
    const res = this.evaluateSymbolSqlWithContext(() => [

      preAggregation.refreshRangeStart && [this.evaluateSql(cube, preAggregation.refreshRangeStart.sql, {}), [], { external: true }],
      preAggregation.refreshRangeEnd && [this.evaluateSql(cube, preAggregation.refreshRangeEnd.sql, {}), [], { external: true }]
    ], { preAggregationQuery: true });
    return res;
  }

  // A filter would wrap a cube's SQL that has its own WHERE, and Cube Store can't read a stream through a nested SELECT
  protected originalSqlPreAggregationSql(cube: string) {
    return this.unfilteredOriginalSql(cube);
  }

  public preAggregationReadOnly(cube: string, preAggregation: any) {
    const [sql] = this.preAggregationSql(cube, preAggregation);
    return preAggregation.type === 'originalSql' && Boolean(KsqlQuery.extractTableFromSimpleSelectAsteriskQuery(sql)) ||
      preAggregation.type === 'rollup' && !!this.dimensionsForSelect().find(d => d.definition().primaryKey);
  }

  public preAggregationAllowUngroupingWithPrimaryKey(_cube: any, _preAggregation: any) {
    return true;
  }

  public static extractTableFromSimpleSelectAsteriskQuery(sql: string) {
    const match = sql.replace(/\n/g, ' ').match(/^\s*select\s+.*\s+from\s+([a-zA-Z0-9_\-`".*]+)\s*/i);
    return match && match[1];
  }
}
