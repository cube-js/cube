import { parseSqlInterval, splitSqlInterval } from '@cubejs-backend/shared';
import { BaseQuery } from './BaseQuery';
import { BaseFilter } from './BaseFilter';
import type { QueryFilterTreeItem } from './QueryTypes';
import type { BaseTimeDimension } from './BaseTimeDimension';

const GRANULARITY_TO_INTERVAL: Record<string, string> = {
  day: 'day',
  week: 'week',
  hour: 'hour',
  minute: 'minute',
  second: 'second',
  month: 'month',
  quarter: 'quarter',
  year: 'year'
};

class PrestodbFilter extends BaseFilter {
  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `LOWER(${column})${not ? ' NOT' : ''} LIKE CONCAT('${p}', LOWER(${this.allocateParam(param)}) , '${s}') ESCAPE '\\'`;
  }

  public castParameter() {
    if (this.definition().type === 'boolean') {
      return 'CAST(? AS BOOLEAN)';
    } else if (this.measure || this.definition().type === 'number') {
      // TODO here can be measure type of string actually
      return 'CAST(? AS DOUBLE)';
    } else if (this.definition().type === 'time' && this.dateFieldType() !== 'string') {
      // A varchar doesn't compare with a timestamp, so a time value is parsed the way date ranges are
      return 'from_iso8601_timestamp(?)';
    }

    return '?';
  }
}

export class PrestodbQuery extends BaseQuery {
  public newFilter(filter: QueryFilterTreeItem) {
    return new PrestodbFilter(this, filter);
  }

  public timeStampParam() {
    return 'from_iso8601_timestamp(?)';
  }

  public timeStampCast(value: string) {
    return `from_iso8601_timestamp(${value})`;
  }

  public dateTimeCast(value: string) {
    return `from_iso8601_timestamp(${value})`;
  }

  /**
   * Lifts a DATE expression to a timestamp so that timezone arithmetic accepts
   * it. `COALESCE` with a NULL timestamp resolves to the common supertype,
   * which triggers the implicit DATE -> TIMESTAMP coercion while leaving both
   * timestamp types intact. Deliberately not `CAST(... AS TIMESTAMP)`: that
   * strips the zone off a `timestamp with time zone` expression, so the
   * subsequent `AT TIME ZONE` reinterprets its wall clock in the session
   * timezone and shifts the result.
   *
   * A promoted DATE lands on midnight and is then converted like any other
   * naive timestamp, which moves its calendar date under a negative offset:
   * `DATE '2024-01-15'` day-truncates to `2024-01-14` for `America/Los_Angeles`.
   * That is what every other dialect does with a date column — `PostgresQuery`
   * reaches the same bucket via `::timestamptz AT TIME ZONE` — so treating DATE
   * specially here would diverge instead.
   */
  protected promoteDateToTimestamp(field: string): string {
    return `COALESCE(${field}, CAST(NULL AS TIMESTAMP))`;
  }

  public override convertTz(field: string) {
    if (!this.timezone) {
      return field;
    }

    const timestampField = this.promoteDateToTimestamp(field);
    const atTimezone = `${timestampField} AT TIME ZONE '${this.timezone}'`;
    return `CAST(date_add('minute', timezone_minute(${atTimezone}), date_add('hour', timezone_hour(${atTimezone}), ${timestampField})) AS TIMESTAMP)`;
  }

  /**
   * Returns sql for source expression floored to timestamps aligned with
   * intervals relative to origin timestamp point.
   * Athena doesn't support INTERVALs directly — using date_diff/date_add.
   * Origin is wrapped in `CAST(... AS TIMESTAMP)` so that `date_add` returns
   * a plain TIMESTAMP rather than `timestamp with time zone` — Hive cannot
   * write the TZ-aware type into an export bucket.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    const intervalParsed = parseSqlInterval(interval);
    const intervalParts = Object.entries(intervalParsed);

    if (intervalParts.length > 1) {
      throw new Error('Athena/Presto supports only simple intervals with one date part');
    }

    const [unit, count] = intervalParts[0];
    const originExpr = `CAST(${this.timeStampCast(`'${origin}'`)} AS TIMESTAMP)`;
    // date_diff truncates toward zero and ignores month-end clamping, so it can be
    // one off either way; check the steps on both sides of it.
    const unitsDiff = `date_diff('${unit}', ${originExpr}, ${source})`;
    const wholeUnitsElapsed = `(${unitsDiff} -
        IF(date_add('${unit}', ${unitsDiff}, ${originExpr}) > ${source}, 1, 0) +
        IF(date_add('${unit}', ${unitsDiff} + 1, ${originExpr}) <= ${source}, 1, 0))`;

    // A double divisor: bigint division would truncate toward zero before floor.
    return `date_add('${unit}',
      CAST(floor(
        ${wholeUnitsElapsed} / DOUBLE '${count}'
      ) AS BIGINT) * ${count},
      ${originExpr}
    )`;
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    return `date_trunc('${GRANULARITY_TO_INTERVAL[granularity]}', ${dimension})`;
  }

  public subtractInterval(date: string, interval: string): string {
    return this.applyInterval('-', date, interval);
  }

  public addInterval(date: string, interval: string): string {
    return this.applyInterval('+', date, interval);
  }

  /**
   * A Presto INTERVAL literal carries a single unit, so a compound interval is applied one unit at
   * a time, coarsest first.
   */
  private applyInterval(operator: '+' | '-', date: string, interval: string): string {
    return splitSqlInterval(interval).reduce(
      (acc, part) => `${acc} ${operator} interval ${this.intervalString(part)}`,
      date
    );
  }

  public intervalString(interval: string): string {
    const [intervalValue, intervalUnit] = interval.split(' ');
    return `'${intervalValue}' ${intervalUnit}`;
  }

  public seriesSql(timeDimension: BaseTimeDimension) {
    const values = timeDimension.timeSeries().map(
      ([from, to]) => `select '${from}' f, '${to}' t`
    ).join(' UNION ALL ');
    return `SELECT from_iso8601_timestamp(dates.f) date_from, from_iso8601_timestamp(dates.t) date_to FROM (${values}) AS dates`;
  }

  public unixTimestampSql() {
    return `to_unixtime(${this.nowTimestampSql()})`;
  }

  public defaultRefreshKeyRenewalThreshold() {
    return 120;
  }

  public defaultEveryRefreshKey() {
    return {
      every: '2 minutes'
    };
  }

  public hllInit(sql: string) {
    return `cast(approx_set(${sql}) as varbinary)`;
  }

  public hllMerge(sql: string) {
    return `cardinality(merge(cast(${sql} as HyperLogLog)))`;
  }

  public hllMergeOnly(sql: string) {
    return `cast(merge(cast(${sql} as HyperLogLog)) as varbinary)`;
  }

  public countDistinctApprox(sql: string) {
    return `approx_distinct(${sql})`;
  }

  public supportGeneratedSeriesForCustomTd() {
    return true;
  }

  protected limitOffsetClause(limit: number | string | null | undefined, offset: number | string | null | undefined) {
    const limitClause = limit != null ? ` LIMIT ${limit}` : '';
    const offsetClause = offset != null ? ` OFFSET ${offset}` : '';
    return `${offsetClause}${limitClause}`;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.functions.DATETRUNC = 'DATE_TRUNC({{ args_concat }})';
    templates.functions.DATEPART = 'DATE_PART({{ args_concat }})';
    templates.functions.APPROXDISTINCT = 'APPROX_DISTINCT({{ args_concat }})';
    templates.functions.DATEDIFF = 'DATE_DIFF(\'{{ date_part }}\', {{ args[1] }}, {{ args[2] }})';
    // DATEADD is being rewritten to DATE_ADD
    templates.functions.DATE_ADD = 'DATE_ADD(\'{{ date_part }}\', {{ interval }}, {{ args[0] }})';
    templates.functions.CURRENTDATE = 'CURRENT_DATE';
    templates.functions.UTCTIMESTAMP = 'CAST(NOW() AT TIME ZONE \'UTC\' AS TIMESTAMP)';
    templates.functions.TRUNC = 'TRUNCATE({{ args_concat }})';
    templates.functions.STRING_AGG = 'ARRAY_JOIN(ARRAY_AGG({% if distinct %}DISTINCT {% endif %}{{ args[0] }}), COALESCE({{ args[1] }}, \'\'))';
    // Presto has no exact percentile aggregate, so PERCENTILE_CONT cannot be pushed
    // down. APPROX_PERCENTILE is the approximate one it does have, and it is the only
    // way to evaluate a median here - including the one DataFusion rewrites
    // APPROX_MEDIAN(expr) into, APPROXPERCENTILECONT(expr, 0.5).
    delete templates.functions.PERCENTILECONT;
    templates.functions.APPROXPERCENTILECONT = 'APPROX_PERCENTILE({{ args_concat }})';
    templates.statements.select = '{% if ctes %} WITH \n' +
          '{{ ctes | join(\',\n\') }}\n' +
          '{% endif %}' +
      'SELECT {% if distinct %}DISTINCT {% endif %}{{ select_concat | map(attribute=\'aliased\') | join(\', \') }}  {% if from %}\n' +
      'FROM (\n  {{ from }}\n) AS {{ from_alias }} {% elif from_prepared %}\n' +
      'FROM {{ from_prepared }}' +
      '{% endif %}' +
      '{% for join in joins %}\n{{ join }}{% endfor %}' +
      '{% if filter %}\nWHERE {{ filter }}{% endif %}' +
      '{% if group_by %} GROUP BY {{ group_by }}{% endif %}' +
      '{% if having %}\nHAVING {{ having }}{% endif %}' +
      '{% if order_by %} ORDER BY {{ order_by | map(attribute=\'expr\') | join(\', \') }}{% endif %}' +
      '{% if offset is not none %}\nOFFSET {{ offset }}{% endif %}' +
      '{% if limit is not none %}\nLIMIT {{ limit }}{% endif %}';
    templates.expressions.extract = 'EXTRACT({{ date_part }} FROM {{ expr }})';
    templates.expressions.interval_single_date_part = 'INTERVAL \'{{ num }}\' {{ date_part }}';
    templates.expressions.timestamp_literal = 'from_iso8601_timestamp(\'{{ value }}\')';
    // Presto requires concat types to be VARCHAR
    templates.expressions.binary = '{% if op == \'||\' %}' +
      '(CAST({{ left }} AS VARCHAR) || CAST({{ right }} AS VARCHAR))' +
      '{% else %}({{ left }} {{ op }} {{ right }}){% endif %}';
    // Trino plans both `a = b OR (a IS NULL AND b IS NULL)` and IS NOT DISTINCT FROM as
    // nested-loop joins; two equalities of one-sided expressions hash-join. The IS NULL
    // equality keeps NULL apart from a value that casts to ''.
    templates.expressions.is_not_distinct_from = '(COALESCE(CAST({{ left }} AS VARCHAR), \'\') = COALESCE(CAST({{ right }} AS VARCHAR), \'\') ' +
      'AND ({{ left }} IS NULL) = ({{ right }} IS NULL))';
    templates.expressions.like = '{{ expr }} {% if negated %}NOT {% endif %}LIKE {{ pattern }}{% if default_escape %} ESCAPE \'\\\'{% endif %}';
    delete templates.expressions.ilike;
    templates.types.string = 'VARCHAR';
    templates.types.float = 'REAL';
    // Presto intervals have a YearMonth or DayTime type variants, but no universal type
    delete templates.types.interval;
    templates.types.binary = 'VARBINARY';
    templates.tesseract.ilike = 'LOWER({{ expr }}) {% if negated %}NOT {% endif %} LIKE {{ pattern }}';
    templates.tesseract.bool_param_cast = 'CAST({{ expr }} AS BOOLEAN)';
    templates.tesseract.number_param_cast = 'CAST({{ expr }} AS DOUBLE)';
    templates.tesseract.time_param_cast = 'from_iso8601_timestamp({{ expr }})';
    templates.filters.like_pattern = 'CONCAT({% if start_wild %}\'%\'{% else %}\'\'{% endif %}, LOWER({{ value }}), {% if end_wild %}\'%\'{% else %}\'\'{% endif %}) ESCAPE \'\\\'';
    // Deliberately restated even though it currently matches the base value:
    // the ESCAPE clause in the like_pattern above hardcodes this character, so
    // the two have to move together. Inheriting it would let a change to the
    // base silently desynchronise the escaping from the clause interpreting it.
    templates.filters.like_escape_char = '\\';
    templates.statements.time_series_select = 'SELECT from_iso8601_timestamp(dates.f) date_from, from_iso8601_timestamp(dates.t) date_to \n' +
    'FROM (\n' +
    '{% for time_item in seria  %}' +
    '    select \'{{ time_item[0] }}\' f, \'{{ time_item[1] }}\' t \n' +
    '{% if not loop.last %} UNION ALL\n{% endif %}' +
    '{% endfor %}' +
    ') AS dates';
    templates.statements.generated_time_series_select = 'SELECT d AS date_from,\n' +
    'date_add(\'MILLISECOND\', -1, d + interval {{ granularity }}) AS date_to\n' +
    'FROM UNNEST(\n' +
    'SEQUENCE(CAST(from_iso8601_timestamp({{ start }}) AS TIMESTAMP), CAST(from_iso8601_timestamp({{ end }}) AS TIMESTAMP), INTERVAL {{ granularity }})\n' +
    ') AS dates(d)';
    templates.statements.generated_time_series_with_cte_range_source = 'SELECT d AS date_from,\n' +
    'date_add(\'MILLISECOND\', -1, d + interval {{ granularity }}) AS date_to\n' +
    'FROM {{ range_source }} CROSS JOIN UNNEST(\n' +
    'SEQUENCE(CAST({{ range_source }}.{{ min_name }} AS TIMESTAMP), CAST({{ range_source }}.{{ max_name }} AS TIMESTAMP), INTERVAL {{ granularity }})\n' +
    ') AS dates(d)';
    return templates;
  }

  public castToString(sql: any): string {
    return `CAST(${sql} as VARCHAR)`;
  }

  public urlEncode(sql: string): string {
    return `url_encode(CAST(${sql} as VARCHAR))`;
  }
}
