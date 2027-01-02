import { parseSqlInterval } from '@cubejs-backend/shared';
import { BaseQuery } from './BaseQuery';
import { ParamAllocator } from './ParamAllocator';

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

class PostgresParamAllocator extends ParamAllocator {
  public paramPlaceHolder(paramIndex: number) {
    return `$${paramIndex + 1}`;
  }
}

export class PostgresQuery extends BaseQuery {
  public newParamAllocator(expressionParams?: unknown[]) {
    return new PostgresParamAllocator(expressionParams);
  }

  public convertTz(field: string): string {
    return `(${field}::timestamptz AT TIME ZONE '${this.timezone}')`;
  }

  public timeGroupedColumn(granularity: string, dimension: string): string {
    return `date_trunc('${GRANULARITY_TO_INTERVAL[granularity]}', ${dimension})`;
  }

  /**
   * Returns sql for source expression floored to timestamps aligned with
   * intervals relative to origin timestamp point.
   * Postgres operates with whole intervals as is without measuring them in plain seconds.
   * This implementation should also work for AWS RedShift.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    const totalMonths = this.monthsInInterval(interval);
    const intervalStr = this.intervalString(interval);

    // Months differ in length, so counting them through epoch seconds drifts by days.
    if (totalMonths !== null) {
      const originTs = `'${origin}'::timestamp`;
      const monthsCrossed = `((EXTRACT(YEAR FROM ${source}) - EXTRACT(YEAR FROM ${originTs})) * 12 +
        EXTRACT(MONTH FROM ${source}) - EXTRACT(MONTH FROM ${originTs}))`;
      const wholeMonthsElapsed = `(${monthsCrossed} -
        CASE WHEN ${originTs} + INTERVAL '1 month' * ${monthsCrossed} > ${source} THEN 1 ELSE 0 END)`;

      // A fractional divisor: Crate's EXTRACT yields integers, whose division truncates toward zero.
      return `(${originTs} + INTERVAL ${intervalStr} * FLOOR(${wholeMonthsElapsed} / ${totalMonths}.0))`;
    }

    return `('${origin}'::timestamp + INTERVAL ${intervalStr} *
      FLOOR(
        EXTRACT(EPOCH FROM (${source} - '${origin}'::timestamp)) /
        EXTRACT(EPOCH FROM INTERVAL ${intervalStr})
      ))`;
  }

  /**
   * The interval's length in months, or null unless it has only year, quarter and month parts.
   */
  protected monthsInInterval(interval: string): number | null {
    const parsed = parseSqlInterval(interval);
    const totalMonths = (parsed.year || 0) * 12 + (parsed.quarter || 0) * 3 + (parsed.month || 0);
    const isMonthBased = totalMonths > 0 && Object.keys(parsed).every(unit => ['year', 'quarter', 'month'].includes(unit));
    return isMonthBased ? totalMonths : null;
  }

  // Postgres reads `quarter` and `week` as fixed spans, so folding them into months and days
  // keeps the interval's meaning. Materialize and RisingWave use this dialect and reject `week`.
  public override intervalString(interval: string): string {
    const parsed = parseSqlInterval(interval);
    if (parsed.quarter) {
      parsed.month = (parsed.month || 0) + parsed.quarter * 3;
      delete parsed.quarter;
    }
    if (parsed.week) {
      parsed.day = (parsed.day || 0) + parsed.week * 7;
      delete parsed.week;
    }
    const normalized = Object.entries(parsed)
      .map(([unit, value]) => `${value} ${unit}${value !== 1 ? 's' : ''}`)
      .join(' ');
    return `'${normalized}'`;
  }

  public hllInit(sql: string): string {
    return `hll_add_agg(hll_hash_any(${sql}))`;
  }

  public hllMerge(sql: string): string {
    return `round(hll_cardinality(hll_union_agg(${sql})))`;
  }

  public hllMergeOnly(sql: string): string {
    return `hll_union_agg(${sql})`;
  }

  public countDistinctApprox(sql: string): string {
    return `round(hll_cardinality(hll_add_agg(hll_hash_any(${sql}))))`;
  }

  public supportGeneratedSeriesForCustomTd() {
    return true;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    // eslint-disable-next-line no-template-curly-in-string
    templates.params.param = '${{ param_index + 1 }}';
    templates.functions.DATETRUNC = 'DATE_TRUNC({{ args_concat }})';
    templates.functions.CONCAT = 'CONCAT({% for arg in args %}CAST({{arg}} AS TEXT){% if not loop.last %},{% endif %}{% endfor %})';
    templates.functions.DATEPART = 'DATE_PART({{ args_concat }})';
    templates.functions.SPLITPART = 'SPLIT_PART({{ args_concat }})';
    templates.functions.CURRENTDATE = 'CURRENT_DATE';
    templates.functions.LEAST = 'LEAST({{ args_concat }})';
    templates.functions.GREATEST = 'GREATEST({{ args_concat }})';
    templates.functions.NOW = 'NOW({{ args_concat }})';
    templates.functions.UTCTIMESTAMP = '(NOW() AT TIME ZONE \'UTC\')';
    // DATEADD is being rewritten to DATE_ADD
    templates.functions.DATE_ADD = '({{ args[0] }} + \'{{ interval }} {{ date_part }}\'::interval)';
    // TODO: is DATEDIFF expr worth documenting?
    templates.functions.DATEDIFF = 'CASE WHEN LOWER(\'{{ date_part }}\') IN (\'year\', \'quarter\', \'month\') THEN (EXTRACT(YEAR FROM AGE(DATE_TRUNC(\'{{ date_part }}\', {{ args[2] }}), DATE_TRUNC(\'{{ date_part }}\', {{ args[1] }}))) * 12 + EXTRACT(MONTH FROM AGE(DATE_TRUNC(\'{{ date_part }}\', {{ args[2] }}), DATE_TRUNC(\'{{ date_part }}\', {{ args[1] }})))) / CASE LOWER(\'{{ date_part }}\') WHEN \'year\' THEN 12 WHEN \'quarter\' THEN 3 WHEN \'month\' THEN 1 END ELSE EXTRACT(EPOCH FROM DATE_TRUNC(\'{{ date_part }}\', {{ args[2] }}) - DATE_TRUNC(\'{{ date_part }}\', {{ args[1] }})) / EXTRACT(EPOCH FROM \'1 {{ date_part }}\'::interval) END::bigint';
    templates.expressions.interval = 'INTERVAL \'{{ interval }}\'';
    templates.expressions.extract = 'EXTRACT({{ date_part }} FROM {{ expr }})';
    templates.expressions.timestamp_literal = 'timestamptz \'{{ value }}\'';
    templates.window_frame_types.groups = 'GROUPS';
    templates.types.string = 'TEXT';
    templates.types.tinyint = 'SMALLINT';
    templates.types.float = 'REAL';
    templates.types.double = 'DOUBLE PRECISION';
    templates.types.binary = 'BYTEA';
    templates.operators.is_not_distinct_from = 'IS NOT DISTINCT FROM';
    templates.statements.generated_time_series_select = 'SELECT {{ date_from }} AS "date_from",\n' +
      '{{ date_to }} AS "date_to" \n' +
      'FROM generate_series({{ start }}::timestamp, {{ end }}:: timestamp, {{ granularity }}::interval) d ';
    templates.statements.generated_time_series_with_cte_range_source = 'SELECT d AS "date_from",\n' +
      'd + interval {{ granularity }} - interval \'1 millisecond\' AS "date_to" \n' +
      'FROM {{ range_source }}, LATERAL generate_series({{ range_source }}.{{ min_name }}, {{ range_source }}.{{ max_name }}, {{ granularity }}::interval) d ';
    return templates;
  }

  public get shouldReuseParams() {
    return true;
  }
}
