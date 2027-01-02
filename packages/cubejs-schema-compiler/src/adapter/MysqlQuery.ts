import moment from 'moment-timezone';
import { escapeIdentifierMySql, getEnv, parseSqlInterval, splitSqlInterval } from '@cubejs-backend/shared';
import { BaseQuery, type BaseQueryOptions } from './BaseQuery';
import type { Compilers } from '../compiler/PrepareCompiler';
import { BaseFilter } from './BaseFilter';
import type { QueryFilterTreeItem } from './QueryTypes';
import { UserError } from '../compiler/UserError';
import { BaseTimeDimension } from './BaseTimeDimension';

const GRANULARITY_TO_INTERVAL: Record<string, (date: string) => string> = {
  day: (date: string) => `DATE_FORMAT(${date}, '%Y-%m-%dT00:00:00.000')`,
  week: (date: string) => `DATE_FORMAT(DATE_ADD('1900-01-01', INTERVAL TIMESTAMPDIFF(WEEK, '1900-01-01', ${date}) WEEK), '%Y-%m-%dT00:00:00.000')`,
  hour: (date: string) => `DATE_FORMAT(${date}, '%Y-%m-%dT%H:00:00.000')`,
  minute: (date: string) => `DATE_FORMAT(${date}, '%Y-%m-%dT%H:%i:00.000')`,
  second: (date: string) => `DATE_FORMAT(${date}, '%Y-%m-%dT%H:%i:%S.000')`,
  month: (date: string) => `DATE_FORMAT(${date}, '%Y-%m-01T00:00:00.000')`,
  quarter: (date: string) => `DATE_ADD('1900-01-01', INTERVAL TIMESTAMPDIFF(QUARTER, '1900-01-01', ${date}) QUARTER)`,
  year: (date: string) => `DATE_FORMAT(${date}, '%Y-01-01T00:00:00.000')`
};

class MysqlFilter extends BaseFilter {
  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `${column}${not ? ' NOT' : ''} LIKE CONCAT('${p}', ${this.allocateParam(param)}, '${s}')`;
  }
}

export class MysqlQuery extends BaseQuery {
  protected readonly useNamedTimezones: boolean;

  protected readonly useGeneratedTimeSeries: boolean;

  public constructor(compilers: Compilers, options: BaseQueryOptions) {
    super(compilers, options);

    this.useNamedTimezones = getEnv('mysqlUseNamedTimezones', { dataSource: this.dataSource });
    this.useGeneratedTimeSeries = getEnv('mysqlUseGeneratedTimeSeries', { dataSource: this.dataSource });
  }

  public newFilter(filter: QueryFilterTreeItem) {
    return new MysqlFilter(this, filter);
  }

  public castToString(sql: string) {
    return `CAST(${sql} as CHAR)`;
  }

  public convertTz(field: string) {
    if (this.useNamedTimezones) {
      return `CONVERT_TZ(${field}, @@session.time_zone, '${this.timezone}')`;
    }

    return `CONVERT_TZ(${field}, @@session.time_zone, '${moment().tz(this.timezone).format('Z')}')`;
  }

  public timeStampCast(value: string) {
    return `TIMESTAMP(convert_tz(${value}, '+00:00', @@session.time_zone))`;
  }

  public timestampFormat() {
    return 'YYYY-MM-DDTHH:mm:ss.SSS';
  }

  public dateTimeCast(value: string) {
    return `TIMESTAMP(${value})`;
  }

  public subtractInterval(date: string, interval: string) {
    return this.applyInterval('DATE_SUB', date, interval);
  }

  public addInterval(date: string, interval: string) {
    return this.applyInterval('DATE_ADD', date, interval);
  }

  /**
   * MySQL compound INTERVAL units only cover contiguous unit ranges (DAY_HOUR, HOUR_SECOND, ...),
   * so an interval it can not spell in one go is applied one unit at a time, coarsest first.
   */
  private applyInterval(fn: string, date: string, interval: string): string {
    const whole = this.tryFormatInterval(interval);
    const parts = whole ? [whole] : splitSqlInterval(interval).map(part => this.formatInterval(part));

    return parts.reduce((acc, part) => `${fn}(${acc}, INTERVAL ${part})`, date);
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    return `CAST(${GRANULARITY_TO_INTERVAL[granularity](dimension)} AS DATETIME)`;
  }

  /**
   * Returns sql for source expression floored to timestamps aligned with
   * intervals relative to origin timestamp point.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    const intervalFormatted = this.formatInterval(interval);
    const timeUnit = this.isIntervalYM(interval) ? 'MONTH' : 'SECOND';
    const originTs = this.dateTimeCast(`'${origin}'`);
    // TIMESTAMPDIFF truncates toward zero and ignores month-end clamping, so it can be
    // one off either way; check the steps on both sides of it.
    const unitsDiff = `TIMESTAMPDIFF(${timeUnit}, ${originTs}, ${source})`;
    const wholeUnitsElapsed = `(${unitsDiff} -
          IF(TIMESTAMPADD(${timeUnit}, ${unitsDiff}, ${originTs}) > ${source}, 1, 0) +
          IF(TIMESTAMPADD(${timeUnit}, ${unitsDiff} + 1, ${originTs}) <= ${source}, 1, 0))`;

    return `TIMESTAMPADD(${timeUnit},
        FLOOR(
          ${wholeUnitsElapsed} /
          TIMESTAMPDIFF(${timeUnit}, '1970-01-01 00:00:00', '1970-01-01 00:00:00' + INTERVAL ${intervalFormatted})
        ) * TIMESTAMPDIFF(${timeUnit}, '1970-01-01 00:00:00', '1970-01-01 00:00:00' + INTERVAL ${intervalFormatted}),
        ${this.dateTimeCast(`'${origin}'`)}
    )`;
  }

  private isIntervalYM(interval: string): boolean {
    return /(year|month|quarter)/i.test(interval);
  }

  /**
   * The input interval with (possible) plural units, like "2 years", "3 months", "4 weeks", "5 days"...
   * will be converted to MYSQL dialect.
   * @see https://dev.mysql.com/doc/refman/8.4/en/expressions.html#temporal-intervals
   */
  private formatInterval(interval: string): string {
    const formatted = this.tryFormatInterval(interval);

    if (!formatted) {
      throw new Error(`Cannot transform interval expression "${interval}" to MySQL dialect`);
    }

    return formatted;
  }

  /**
   * The formatted interval, or undefined when MySQL has no single INTERVAL spelling for it.
   */
  private tryFormatInterval(interval: string): string | undefined {
    const intervalParsed = parseSqlInterval(interval);
    const intKeys = Object.keys(intervalParsed).length;

    if (intervalParsed.year && intKeys === 1) {
      return `${intervalParsed.year} YEAR`;
    } else if (intervalParsed.year && intervalParsed.month && intKeys === 2) {
      return `'${intervalParsed.year}-${intervalParsed.month}' YEAR_MONTH`;
    } else if (intervalParsed.quarter && intKeys === 1) {
      return `${intervalParsed.quarter} QUARTER`;
    } else if (intervalParsed.month && intKeys === 1) {
      return `${intervalParsed.month} MONTH`;
    } else if (intervalParsed.week && intKeys === 1) {
      return `${intervalParsed.week} WEEK`;
    } else if (intervalParsed.day && intKeys === 1) {
      return `${intervalParsed.day} DAY`;
    } else if (intervalParsed.day && intervalParsed.hour && intKeys === 2) {
      return `'${intervalParsed.day} ${intervalParsed.hour}' DAY_HOUR`;
    } else if (intervalParsed.day && intervalParsed.hour && intervalParsed.minute && intKeys === 3) {
      return `'${intervalParsed.day} ${intervalParsed.hour}:${intervalParsed.minute}' DAY_MINUTE`;
    } else if (intervalParsed.day && intervalParsed.hour && intervalParsed.minute && intervalParsed.second && intKeys === 4) {
      return `'${intervalParsed.day} ${intervalParsed.hour}:${intervalParsed.minute}:${intervalParsed.second}' DAY_SECOND`;
    } else if (intervalParsed.hour && intervalParsed.minute && intKeys === 2) {
      return `'${intervalParsed.hour}:${intervalParsed.minute}' HOUR_MINUTE`;
    } else if (intervalParsed.hour && intervalParsed.minute && intervalParsed.second && intKeys === 3) {
      return `'${intervalParsed.hour}:${intervalParsed.minute}:${intervalParsed.second}' HOUR_SECOND`;
    } else if (intervalParsed.minute && intervalParsed.second && intKeys === 2) {
      return `'${intervalParsed.minute}:${intervalParsed.second}' MINUTE_SECOND`;
    } else if (intervalParsed.hour && intKeys === 1) {
      return `${intervalParsed.hour} HOUR`;
    } else if (intervalParsed.minute && intKeys === 1) {
      return `${intervalParsed.minute} MINUTE`;
    } else if (intervalParsed.second && intKeys === 1) {
      return `${intervalParsed.second} SECOND`;
    } else if (intervalParsed.millisecond && intKeys === 1) {
      // MySQL doesn't support MILLISECOND, use MICROSECOND instead (1ms = 1000μs)
      return `${intervalParsed.millisecond * 1000} MICROSECOND`;
    }

    return undefined;
  }

  public escapeColumnName(name: string): string {
    return escapeIdentifierMySql(name);
  }

  public seriesSql(timeDimension: BaseTimeDimension): string {
    const values = timeDimension.timeSeries().map(
      ([from, to]) => `select '${from}' f, '${to}' t`
    ).join(' UNION ALL ');
    return `SELECT TIMESTAMP(dates.f) date_from, TIMESTAMP(dates.t) date_to FROM (${values}) AS dates`;
  }

  public concatStringsSql(strings: string[]): string {
    return `CONCAT(${strings.join(', ')})`;
  }

  // The driver binds params client-side and replaces every `?`, even inside a string literal.
  protected linkUrlLiteral(text: string): string {
    if (!text.includes('?')) {
      return this.escapeStringLiteral(text);
    }
    const parts = text.split('?').map((part) => this.escapeStringLiteral(part));
    return `CONCAT(${parts.join(', CHAR(63 USING utf8mb4), ')})`;
  }

  public unixTimestampSql(): string {
    return 'UNIX_TIMESTAMP()';
  }

  public wrapSegmentForDimensionSelect(sql: string): string {
    return `IF(${sql}, 1, 0)`;
  }

  public preAggregationTableName(cube: string, preAggregationName: string, skipSchema: boolean): string {
    const name = super.preAggregationTableName(cube, preAggregationName, skipSchema);
    // The limit is the data source's, so it applies to the name there, whatever Cube Store's is
    const sourceName = this.sourcePreAggregationTableName(cube, preAggregationName, skipSchema);
    if (sourceName.length > 64) {
      throw new UserError(`MySQL can not work with table names that longer than 64 symbols. Consider using the 'sqlAlias' attribute in your cube and in your pre-aggregation definition for ${sourceName}.`);
    }
    return name;
  }

  public supportGeneratedSeriesForCustomTd(): boolean {
    return this.useGeneratedTimeSeries;
  }

  public intervalString(interval: string): string {
    return this.formatInterval(interval);
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.functions.STRING_AGG = 'GROUP_CONCAT({% if distinct %}DISTINCT {% endif %}{{ args[0] }} SEPARATOR {{ args[1] }})';
    templates.functions.UTCTIMESTAMP = 'UTC_TIMESTAMP()';
    // DATEADD is being rewritten to DATE_ADD, which reports sub-day intervals in
    // milliseconds. MySQL has no MILLISECOND unit, so those are scaled to microseconds
    templates.functions.DATE_ADD = 'DATE_ADD({{ args[0] }}, INTERVAL '
      + '{% if date_part == "MILLISECOND" %}{{ interval }}000 MICROSECOND'
      + '{% else %}{{ interval }} {{ date_part }}{% endif %})';
    // PERCENTILE_CONT works but requires PARTITION BY
    delete templates.functions.PERCENTILECONT;
    delete templates.functions.WIDTH_BUCKET;
    templates.quotes.identifiers = '`';
    templates.quotes.escape = '``';
    // NOTE: this template contains a comma; two order expressions are being generated
    templates.expressions.sort = '{{ expr }} IS NULL {% if nulls_first %}DESC{% else %}ASC{% endif %}, {{ expr }} {% if asc %}ASC{% else %}DESC{% endif %}';
    // MySQL `/` returns DECIMAL even for integer operands; DIV discards the
    // fractional part (truncation toward zero), matching PostgreSQL (-5 DIV 2 = -2)
    templates.expressions.int_division = '({{ left }} DIV {{ right }})';
    // Timestamp constants arrive as ISO-8601 UTC strings ('2021-01-01T00:00:00.000Z').
    // MySQL parses the 'T'/'Z' markers only with a "Truncated incorrect datetime value"
    // warning and ignores the zone, so both markers are stripped instead. The driver
    // pins the session time zone to UTC, which keeps the naive literal on the same
    // instant. The base template renders the value bare, which is invalid MySQL syntax
    templates.expressions.timestamp_literal = 'TIMESTAMP(\'{{ value | replace("T", " ") | replace("Z", "") }}\')';
    delete templates.expressions.ilike;
    templates.types.string = 'CHAR';
    templates.types.boolean = 'TINYINT';
    templates.types.timestamp = 'DATETIME';
    delete templates.types.interval;
    templates.types.binary = 'BLOB';
    // MySQL has no FULL OUTER JOIN
    delete templates.join_types.full;

    templates.expressions.concat_strings = 'CONCAT({{ strings | join(\',\' ) }})';

    templates.filters.like_pattern = 'CONCAT({% if start_wild %}\'%\'{% else %}\'\'{% endif %}, LOWER({{ value }}), {% if end_wild %}\'%\'{% else %}\'\'{% endif %})';
    templates.tesseract.ilike = 'LOWER({{ expr }}) {% if negated %}NOT {% endif %}LIKE {{ pattern }}';

    templates.statements.time_series_select = 'SELECT TIMESTAMP(dates.f) date_from, TIMESTAMP(dates.t) date_to \n' +
      'FROM (\n' +
      '{% for time_item in seria  %}' +
      '    select \'{{ time_item[0] }}\' f, \'{{ time_item[1] }}\' t \n' +
      '{% if not loop.last %} UNION ALL\n{% endif %}' +
      '{% endfor %}' +
      ') AS dates';

    // Generated (recursive CTE based) time series. Recursive CTEs require
    // MySQL 8.0+, so they are only registered when explicitly enabled via
    // CUBEJS_DB_MYSQL_USE_GENERATED_TIME_SERIES. When absent, the Tesseract
    // planner falls back to the portable VALUES/UNION ALL `time_series_select`
    // template, which also works on MySQL 5.6/5.7.
    //
    // The template body becomes the content of the series CTE, so it
    // self-references that CTE (`series_name`) for recursion (no nested WITH). The
    // outer WITH is emitted as `WITH RECURSIVE` because the
    // `generated_time_series_recursive` marker below is present.
    if (this.useGeneratedTimeSeries) {
      templates.statements.generated_time_series_select =
        'SELECT CAST(TIMESTAMP({{ start }}) AS DATETIME(6)) AS date_from,\n' +
        '       CAST(DATE_SUB(DATE_ADD(TIMESTAMP({{ start }}), INTERVAL {{ granularity }}), INTERVAL 1000 MICROSECOND) AS DATETIME(6)) AS date_to\n' +
        'UNION ALL\n' +
        'SELECT DATE_ADD(date_from, INTERVAL {{ granularity }}),\n' +
        '       CAST(DATE_SUB(DATE_ADD(DATE_ADD(date_from, INTERVAL {{ granularity }}), INTERVAL {{ granularity }}), INTERVAL 1000 MICROSECOND) AS DATETIME(6))\n' +
        'FROM {{ series_name }}\n' +
        'WHERE DATE_ADD(date_from, INTERVAL {{ granularity }}) <= TIMESTAMP({{ end }})';

      templates.statements.generated_time_series_with_cte_range_source =
        'SELECT CAST({{ range_source }}.{{ min_name }} AS DATETIME(6)) AS date_from,\n' +
        '       CAST(DATE_SUB(DATE_ADD({{ range_source }}.{{ min_name }}, INTERVAL {{ granularity }}), INTERVAL 1000 MICROSECOND) AS DATETIME(6)) AS date_to,\n' +
        '       {{ range_source }}.{{ max_name }} AS max_date\n' +
        'FROM {{ range_source }}\n' +
        'UNION ALL\n' +
        'SELECT DATE_ADD(date_from, INTERVAL {{ granularity }}),\n' +
        '       CAST(DATE_SUB(DATE_ADD(DATE_ADD(date_from, INTERVAL {{ granularity }}), INTERVAL {{ granularity }}), INTERVAL 1000 MICROSECOND) AS DATETIME(6)),\n' +
        '       max_date\n' +
        'FROM {{ series_name }}\n' +
        'WHERE DATE_ADD(date_from, INTERVAL {{ granularity }}) <= max_date';

      // Marker (presence-only) telling the Tesseract planner that the generated
      // time series is a self-referencing recursive CTE and the outer WITH must
      // be emitted as `WITH RECURSIVE`.
      templates.statements.generated_time_series_recursive = 'true';
    }
    templates.expressions.wrap_segment_select = 'IF({{ expr }}, 1, 0)';
    templates.expressions.wrap_segment_filter = '{{ expr }} = 1';

    return templates;
  }
}
