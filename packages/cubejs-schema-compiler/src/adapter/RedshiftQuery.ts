import { parseSqlInterval } from '@cubejs-backend/shared';
import { PostgresQuery } from './PostgresQuery';
import type { BaseTimeDimension } from './BaseTimeDimension';

export class RedshiftQuery extends PostgresQuery {
  public seriesSql(timeDimension: BaseTimeDimension): string {
    const values = timeDimension.timeSeries().map(
      ([from, to]) => `select '${from}' f, '${to}' t`
    ).join(' UNION ALL ');
    return `SELECT dates.f::timestamp date_from, dates.t::timestamp date_to FROM (${values}) dates`;
  }

  public nowTimestampSql() {
    return 'GETDATE()';
  }

  /**
   * Redshift doesn't support Interval values with month or year parts (as Postgres does)
   * so we need to make date math on our own.
   */
  public override subtractInterval(date: string, interval: string): string {
    const intervalParsed = parseSqlInterval(interval);
    let result = date;

    for (const [datePart, intervalValue] of Object.entries(intervalParsed)) {
      result = `DATEADD(${datePart}, ${-intervalValue}, ${result})`;
    }

    return result;
  }

  /**
   * Redshift doesn't support Interval values with month or year parts (as Postgres does)
   * so we need to make date math on our own.
   */
  public override addInterval(date: string, interval: string): string {
    const intervalParsed = parseSqlInterval(interval);
    let result = date;

    for (const [datePart, intervalValue] of Object.entries(intervalParsed)) {
      result = `DATEADD(${datePart}, ${intervalValue}, ${result})`;
    }

    return result;
  }

  /**
   * Redshift doesn't support Interval values with month or year parts (as Postgres does)
   * so we need to make date math on our own.
   */
  public override dateBin(interval: string, source: string, origin: string): string {
    const intervalParsed = parseSqlInterval(interval);

    if ((intervalParsed.year || intervalParsed.month || intervalParsed.quarter) &&
        (intervalParsed.week || intervalParsed.day || intervalParsed.hour || intervalParsed.minute || intervalParsed.second)) {
      throw new Error(`Complex intervals like "${interval}" are not supported. Please use Year to Month or Day to second intervals`);
    }

    if (intervalParsed.year || intervalParsed.month || intervalParsed.quarter) {
      let totalMonths = 0;

      if (intervalParsed.year) {
        totalMonths += intervalParsed.year * 12;
      }

      if (intervalParsed.quarter) {
        totalMonths += intervalParsed.quarter * 3;
      }

      if (intervalParsed.month) {
        totalMonths += intervalParsed.month;
      }

      const originTs = this.dateTimeCast(`'${origin}'`);
      // DATEDIFF counts month boundaries crossed: one too many when the origin sits
      // later within its month than the source does.
      const monthsCrossed = `DATEDIFF(month, ${originTs}, ${source})`;
      const wholeMonthsElapsed = `(${monthsCrossed} -
        CASE WHEN DATEADD(month, ${monthsCrossed}, ${originTs}) > ${source} THEN 1 ELSE 0 END)`;

      return `DATEADD(
      month,
      (FLOOR(${wholeMonthsElapsed}::float / ${totalMonths}) * ${totalMonths})::int,
      ${originTs}
    )`;
    }

    // For days and lower intervals - we can reuse Postgres version
    return super.dateBin(interval, source, origin);
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.functions.DLOG10 = 'LOG(10, {{ args_concat }})';
    templates.functions.APPROXDISTINCT = 'APPROXIMATE COUNT(DISTINCT {{ args_concat }})';
    // Redshift clusters always run in UTC and GETDATE() is supported on compute
    // nodes, unlike NOW(), which is a leader node–only function.
    templates.functions.UTCTIMESTAMP = 'GETDATE()';
    templates.functions.DATEDIFF = 'DATEDIFF({{ date_part }}, {{ args[1] }}, {{ args[2] }})';
    // DATEADD is being rewritten to DATE_ADD
    templates.functions.DATE_ADD = 'DATEADD({{ date_part }}, {{ interval }}, {{ args[0] }})';
    templates.functions.STRING_AGG = 'LISTAGG({% if distinct %}DISTINCT {% endif %}{{ args_concat }})';
    templates.statements.time_series_select = 'SELECT dates.f::timestamp date_from, dates.t::timestamp date_to \n' +
    'FROM (\n' +
    '{% for time_item in seria  %}' +
    '    select \'{{ time_item[0] }}\' f, \'{{ time_item[1] }}\' t \n' +
    '{% if not loop.last %} UNION ALL\n{% endif %}' +
    '{% endfor %}' +
    ') AS dates';
    delete templates.statements.generated_time_series_select;
    delete templates.operators.is_not_distinct_from;
    delete templates.functions.COVAR_POP;
    delete templates.functions.COVAR_SAMP;
    delete templates.window_frame_types.range;
    delete templates.window_frame_types.groups;
    templates.types.binary = 'VARBINARY';
    return templates;
  }
}
