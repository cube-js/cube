import { escapeIdentifierBackslash, getEnv, parseSqlInterval, splitSqlInterval } from '@cubejs-backend/shared';
import { BaseQuery, type BaseQueryOptions } from './BaseQuery';
import type { Compilers } from '../compiler/PrepareCompiler';
import { BaseFilter } from './BaseFilter';
import type { QueryFilterTreeItem } from './QueryTypes';
import type { EvaluatedPreAggregationDefinition } from './PreAggregations';
import { UserError } from '../compiler/UserError';
import { BaseTimeDimension } from './BaseTimeDimension';

const GRANULARITY_TO_INTERVAL: Record<string, string> = {
  day: 'Day',
  hour: 'Hour',
  minute: 'Minute',
  second: 'Second',
  month: 'Month',
  quarter: 'Quarter',
  year: 'Year',
};

class ClickHouseFilter extends BaseFilter {
  declare protected readonly query: ClickHouseQuery;

  public conditionSql(columnSql: string): string {
    return super.conditionSql(this.castsBooleanColumn() ? `toBool(${columnSql})` : columnSql);
  }

  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `${column} ${not ? 'NOT' : ''} ILIKE CONCAT('${p}', ${this.allocateParam(param)}, '${s}')`;
  }

  // ClickHouse rejects an ISO-8601 string ('2025-06-30T00:00:00.000Z') where it converts it to a
  // date/time type itself, so time values are parsed, keeping offset and microseconds. A value with
  // no offset is UTC, as for date ranges, and pinning it keeps a Date matching off a UTC server.
  public castParameter() {
    // A predicate evaluates to UInt8, which refuses a 'true' string where `toBool` accepts it
    if (this.definition().type === 'boolean') {
      return 'toBool(?)';
    }
    if (this.measure || this.definition().type === 'number') {
      // TODO here can be measure type of string actually
      return 'toFloat64(?)';
    }
    if (this.parsesTimeValues()) {
      return 'parseDateTime64BestEffort(?, 6, \'UTC\')';
    }
    return '?';
  }

  // An IN set converts its elements to the left side's type, which a parsed DateTime64 fails and
  // which turns a String column against Bool values into no rows at all, and ClickHouse rewrites
  // three `=` or more into IN, so each value is a closed range of its own
  public equalsWhere(column: string): string {
    if (!this.comparesValuesOneByOne() || this.isArrayValues() || this.valuesContainNull()) {
      return super.equalsWhere(column);
    }
    // Even a single value: an OR group of single equalities would form the same chain
    return this.inWhere(column);
  }

  public inWhere(column: string): string {
    if (!this.comparesValuesOneByOne()) {
      return super.inWhere(column);
    }
    return `(${this.castParams().map(v => `(${column} >= ${v} AND ${column} <= ${v})`).join(' OR ')})${this.orIsNullCheck(column, false)}`;
  }

  public notInWhere(column: string): string {
    if (!this.comparesValuesOneByOne()) {
      return super.notInWhere(column);
    }
    return `(${this.castParams().map(v => `(${column} < ${v} OR ${column} > ${v})`).join(' AND ')})${this.orIsNullCheck(column, true)}`;
  }

  // A `field_type: string` member keeps its values as text, as its date ranges do
  protected parsesTimeValues(): boolean {
    return !this.measure && this.definition().type === 'time' && this.dateFieldType() !== 'string';
  }

  protected comparesValuesOneByOne(): boolean {
    return this.parsesTimeValues() || (this.definition().type === 'boolean' && this.query.strictBooleanFilters);
  }

  protected castsBooleanColumn(): boolean {
    return this.definition().type === 'boolean' && !this.query.strictBooleanFilters &&
      ['equals', 'notEquals', 'in', 'notIn'].includes(this.operator);
  }

  protected castParams(): string[] {
    return this.filterParams().map(p => this.allocateCastParam(p));
  }
}

export class ClickHouseQuery extends BaseQuery {
  public readonly strictBooleanFilters: boolean;

  public constructor(compilers: Compilers, options: BaseQueryOptions) {
    super(compilers, options);

    this.strictBooleanFilters = getEnv('clickhouseStrictBooleanFilters', { dataSource: this.dataSource });
  }

  public newFilter(filter: QueryFilterTreeItem) {
    return new ClickHouseFilter(this, filter);
  }

  public escapeColumnName(name: string) {
    return escapeIdentifierBackslash(name);
  }

  public convertTz(field: string) {
    // toTimeZone rejects a Date, hence the toDateTime64. Scale 6 keeps a DateTime64 column's
    // sub-second part; 9 would cap the range at 2262.
    return `toTimeZone(toDateTime64(${field}, 6), '${this.timezone}')`;
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    if (granularity === 'week') {
      return `toDateTime64(toMonday(${dimension}, '${this.timezone}'), 0, '${this.timezone}')`;
    } else {
      const interval = GRANULARITY_TO_INTERVAL[granularity];
      const toDateTime64 = `toDateTime64(${dimension}, 0, '${this.timezone}')`;
      const toStartOfInterval = `toStartOf${interval}(${dimension}, '${this.timezone}')`;
      const internalConversion = granularity === 'second' ? toDateTime64 : toStartOfInterval;
      return `toDateTime64(${internalConversion}, 0, '${this.timezone}')`;
    }
  }

  /**
   * Returns SQL for source expression floored to timestamps aligned with
   * intervals relative to the origin timestamp point.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    // Pass timezone to dateTimeCast to ensure origin is in the same timezone as a source, because ClickHouse aligns
    // both timestamps internally to the same timezone before computing the difference, causing an unintended offset.
    const originAligned = this.dateTimeCast(`'${origin}'`, this.timezone);
    const intervalFormatted = this.formatInterval(interval);
    const timeUnit = this.diffTimeUnitForInterval(interval);
    const beginOfTime = 'fromUnixTimestamp(0)';

    return `date_add(${timeUnit},
        FLOOR(
          date_diff(${timeUnit}, ${originAligned}, ${source}) /
          date_diff(${timeUnit}, ${beginOfTime}, ${beginOfTime} + ${intervalFormatted})
        ) * date_diff(${timeUnit}, ${beginOfTime}, ${beginOfTime} + ${intervalFormatted}),
        ${originAligned}
    )`;
  }

  public subtractInterval(date: string, interval: string): string {
    return this.applyInterval('subDate', date, interval);
  }

  public addInterval(date: string, interval: string): string {
    return this.applyInterval('addDate', date, interval);
  }

  /**
   * `subDate` and `addDate` take one interval, and a sum of intervals of different units is a
   * Tuple they reject, so a compound interval is applied one unit at a time, coarsest first.
   */
  private applyInterval(fn: string, date: string, interval: string): string {
    return splitSqlInterval(interval).reduce(
      (acc, part) => `${fn}(${acc}, ${this.formatInterval(part)})`,
      date
    );
  }

  /**
   * The input interval with (possible) plural units, like "2 years", "3 months", "4 weeks", "5 days"...
   * will be converted to ClickHouse form of sum of single intervals.
   * @see https://clickhouse.com/docs/en/sql-reference/data-types/special-data-types/interval
   */
  private formatInterval(interval: string): string {
    const intervalParsed = parseSqlInterval(interval);

    return Object.entries(intervalParsed)
      .map(([key, value]) => `INTERVAL ${value} ${key.toUpperCase()}`)
      .join(' + ');
  }

  public timeStampCast(value: string): string {
    return this.dateTimeCast(value);
  }

  public dateTimeCast(value: string, timezone?: string): string {
    // This is critical for custom granularity, because timezone should be aligned between origin and source column, otherwise
    // clickhouse will align the source column to the origin timezone, which will cause an unintended offset.
    if (timezone) {
      // Use precision 3 for milliseconds to match the format 'YYYY-MM-DDTHH:mm:ss.SSS'
      return `toDateTime64(${value}, 3, '${timezone}')`;
    }

    // value is an ISO8601 string. A second-precision DateTime would turn a range end at `23:59:59.999`
    // into `23:59:59` and drop the rows within the range's last second
    return `parseDateTime64BestEffort(${value}, ${this.timestampPrecision()})`;
  }

  public dimensionsJoinCondition(leftAlias: string, rightAlias: string) {
    const dimensionAliases = this.dimensionAliasNames();
    if (!dimensionAliases.length) {
      return '1 = 1';
    }
    return dimensionAliases
      .map(alias => `(assumeNotNull(${leftAlias}.${alias}) = assumeNotNull(${rightAlias}.${alias}))`)
      .join(' AND ');
  }

  public override orderHashToString(hash: { id: string, desc: boolean }) {
    //
    // ClickHouse doesn't support order by index column, so map these to the alias names
    //

    if (!hash || !hash.id) {
      return null;
    }

    const fieldAlias = this.getFieldAlias(hash.id);

    if (fieldAlias === null) {
      return null;
    }

    const direction = hash.desc ? 'DESC' : 'ASC';
    return `${fieldAlias} ${direction}`;
  }

  public groupByClause() {
    if (this.ungrouped) {
      return '';
    }
    //
    // ClickHouse doesn't support group by index column, so map these to the alias names
    //

    const names = this.dimensionAliasNames();
    return names.length ? ` GROUP BY ${names.join(', ')}` : '';
  }

  public primaryKeyCount(cubeName: string, distinct: boolean) {
    const primaryKeys = this.cubeEvaluator.primaryKeys[cubeName];
    const primaryKeySql = primaryKeys.length > 1 ?
      this.concatStringsSql(primaryKeys.map((pk) => this.castToString(this.primaryKeySql(pk, cubeName)))) :
      this.primaryKeySql(primaryKeys[0], cubeName);
    if (distinct) {
      return `uniqExact(${primaryKeySql})`;
    } else {
      return `count(${primaryKeySql})`;
    }
  }

  public castToString(sql: string) {
    return `CAST(${sql} as Nullable(String))`;
  }

  public seriesSql(timeDimension: BaseTimeDimension) {
    /*
    postgres uses :

    SELECT parseDateTimeBestEffort(date_from), parseDateTimeBestEffort(date_to) FROM
    (
        VALUES
          ('2017-01-01T00:00:00.000', '2017-01-01T23:59:59.999'),
          ('2017-01-02T00:00:00.000', '2017-01-02T23:59:59.999'),
          ('2017-01-03T00:00:00.000', '2017-01-03T23:59:59.999'),
          ('2017-01-04T00:00:00.000', '2017-01-04T23:59:59.999'),
          ('2017-01-05T00:00:00.000', '2017-01-05T23:59:59.999'),
          ('2017-01-06T00:00:00.000', '2017-01-06T23:59:59.999'),
          ('2017-01-07T00:00:00.000', '2017-01-07T23:59:59.999'),
          ('2017-01-08T00:00:00.000', '2017-01-08T23:59:59.999'),
          ('2017-01-09T00:00:00.000', '2017-01-09T23:59:59.999'),
          ('2017-01-10T00:00:00.000', '2017-01-10T23:59:59.999')
        ) AS dates (date_from, date_to)
      ) AS `visitors.created_at_series`

    */
    /*

   ClickHouse uses :

     select
      parseDateTimeBestEffort(arrayJoin(['2017-01-01T00:00:00.000','2017-01-02T00:00:00.000'])) as date_from,
      parseDateTimeBestEffort(arrayJoin(['2017-01-01T23:59:59.999','2017-01-02T23:59:59.999'])) as date_to
      ...
   )
   */

    const datesFrom: string[] = [];
    const datesTo: string[] = [];

    timeDimension.timeSeries().forEach(([from, to]) => {
      datesFrom.push(from);
      datesTo.push(to);
    });

    return `SELECT parseDateTimeBestEffort(arrayJoin(['${datesFrom.join('\',\'')}'])) as date_from, parseDateTimeBestEffort(arrayJoin(['${datesTo.join('\',\'')}'])) as date_to`;
  }

  public concatStringsSql(strings: string[]) {
    // eslint-disable-next-line prefer-template
    return 'toString(' + strings.join(') || toString(') + ')';
  }

  public unixTimestampSql() {
    return `toUnixTimestamp(${this.nowTimestampSql()})`;
  }

  public preAggregationLoadSql(cube: string, preAggregation: EvaluatedPreAggregationDefinition, tableName: string) {
    const sqlAndParams = this.preAggregationSql(cube, preAggregation);
    if (!preAggregation.indexes) {
      throw new UserError('ClickHouse doesn\'t support pre-aggregations without indexes');
    }
    const firstIndexName = Object.keys(preAggregation.indexes)[0];
    const indexColumns = this.evaluateIndexColumns(cube, preAggregation.indexes[firstIndexName]);
    return [`CREATE TABLE ${tableName} ENGINE = MergeTree() ORDER BY (${indexColumns.join(', ')}) ${this.asSyntaxTable} ${sqlAndParams[0]}`, sqlAndParams[1]];
  }

  public countDistinctApprox(sql: string): string {
    return `uniq(${sql})`;
  }

  public createIndexSql(indexName: string, tableName: string, escapedColumns: string[]) {
    return `ALTER TABLE ${tableName} ADD INDEX ${indexName} (${escapedColumns.join(', ')}) TYPE minmax GRANULARITY 1`;
  }

  // ClickHouse predicates evaluate to UInt8, which a pre-aggregation would store as an integer
  public wrapBooleanDimension(sql: string) {
    return `toBool(${sql})`;
  }

  public wrapSegmentForDimensionSelect(sql: string) {
    return `toBool(${sql})`;
  }

  public dimensionColumns(cubeAlias: string) {
    // For the top-level SELECT statement, explicitly set the column alias.
    // Clickhouse sometimes includes the "q_0" prefix in the column name, and this
    // leads to errors during the result mapping.
    if (cubeAlias === 'q_0') {
      return this.dimensionAliasNames().map(alias => `${cubeAlias}.${alias} ${alias}`);
    } else {
      return super.dimensionColumns(cubeAlias);
    }
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.functions.DATETRUNC = 'DATE_TRUNC({{ args_concat }})';
    templates.functions.UTCTIMESTAMP = 'now(\'UTC\')';
    templates.functions.APPROXDISTINCT = 'uniq({{ args_concat }})';
    templates.functions.STRING_AGG = 'arrayStringConcat(group{% if distinct %}Uniq{% endif %}Array({{ args[0] }}), {{ args[1] }})';
    // DATEADD is being rewritten to DATE_ADD. The operator form is used instead of
    // addDate(), which only exists since ClickHouse 23.9
    templates.functions.DATE_ADD = '({{ args[0] }} + INTERVAL {{ interval }} {{ date_part }})';
    // TODO: Introduce additional filter in jinja? or parseDateTimeBestEffort?
    // https://github.com/ClickHouse/ClickHouse/issues/19351
    templates.expressions.timestamp_literal = 'parseDateTimeBestEffort(\'{{ value }}\')';
    delete templates.functions.PERCENTILECONT;
    delete templates.expressions.like_escape;
    templates.quotes.identifiers = '`';
    templates.quotes.escape = '\\`';
    // ClickHouse spells its string type `String`, and case-sensitively so
    templates.types.string = 'String';
    // A ClickHouse type holds no NULL of its own, so a cast that has to produce one
    // names the nullable form of the type instead
    templates.types.nullable = 'Nullable({{ data_type }})';
    templates.types.boolean = 'BOOL';
    templates.expressions.wrap_boolean_dimension = 'toBool({{ expr }})';
    templates.expressions.wrap_segment_select = 'toBool({{ expr }})';
    templates.tesseract.bool_param_cast = 'toBool({{ expr }})';
    templates.types.timestamp = 'DATETIME';
    delete templates.types.time;
    // ClickHouse intervals have a distinct type for each granularity
    delete templates.types.interval;
    delete templates.types.binary;
    templates.expressions.is_not_distinct_from = 'isNotDistinctFrom({{ left }}, {{ right }})';
    // ClickHouse `/` always returns Float64; intDiv is integer division truncating
    // toward zero, matching PostgreSQL (intDiv(-7, 2) = -3 despite docs saying
    // "rounded down")
    templates.expressions.int_division = 'intDiv({{ left }}, {{ right }})';
    // A time member, and a boolean one under strict boolean filters, is compared with each value
    // on its own, see ClickHouseFilter
    templates.tesseract.time_param_cast = 'parseDateTime64BestEffort({{ expr }}, 6, \'UTC\')';
    templates.filters.time_in = '({% for value in values %}({{ column }} >= {{ value }} AND {{ column }} <= {{ value }})' +
      '{% if not loop.last %} OR {% endif %}{% endfor %}){{ is_null_check }}';
    templates.filters.time_not_in = '({% for value in values %}({{ column }} < {{ value }} OR {{ column }} > {{ value }})' +
      '{% if not loop.last %} AND {% endif %}{% endfor %}){{ is_null_check }}';
    if (this.strictBooleanFilters) {
      templates.filters.boolean_in = templates.filters.time_in;
      templates.filters.boolean_not_in = templates.filters.time_not_in;
    } else {
      templates.tesseract.bool_column_cast = 'toBool({{ expr }})';
    }

    templates.statements.time_series_select = 'SELECT parseDateTimeBestEffort(dates.f) date_from, parseDateTimeBestEffort(dates.t) date_to \n' +
    'FROM (\n' +
    '{% for time_item in seria  %}' +
    '    select \'{{ time_item[0] }}\' f, \'{{ time_item[1] }}\' t \n' +
    '{% if not loop.last %} UNION ALL\n{% endif %}' +
    '{% endfor %}' +
    ') AS dates';

    // ClickHouse rejects a bare UNION unless `union_default_mode` is set, so a set
    // operation has to say which one it is. A LIMIT after a parenthesized last operand
    // is a syntax error, so a bounded set operation is read through a derived table.
    templates.statements.union = '{% if limit is not none %}SELECT * FROM (\n{% endif %}' +
      '{% for query in queries %}(\n' +
      '{{ query | indent(2, true) }}\n' +
      ')' +
      '{% if not loop.last %}\nUNION {% if distinct %}DISTINCT{% else %}ALL{% endif %} {% endif %}' +
      '{% endfor %}' +
      '{% if limit is not none %}\n) AS union_result\nLIMIT {{ limit }}{% endif %}';

    return templates;
  }
}
