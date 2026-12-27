import { getEnv, parseSqlInterval, SQL_INTERVAL_UNITS } from '@cubejs-backend/shared';
import type { BaseTimeDimension } from './BaseTimeDimension';
import { applyCubeStoreEngineTemplates } from './CubeStoreQuery';
import { PostgresQuery } from './PostgresQuery';

/**
 * The SQL API passes date parts of DATEDIFF as they are in the query. Same aliases as in CubeSQL's own DATEDIFF.
 */
const DATE_PART_ALIASES: Record<string, string> = Object.fromEntries(
  Object.entries({
    microsecond: ['microseconds', 'us', 'usec', 'usecs'],
    millisecond: ['milliseconds', 'ms', 'msec', 'msecs'],
    second: ['seconds', 's', 'sec', 'secs'],
    minute: ['minutes', 'm', 'min', 'mins'],
    hour: ['hours', 'h', 'hr', 'hrs'],
    day: ['days', 'd'],
    week: ['weeks', 'w'],
    month: ['months', 'mon', 'mons'],
    quarter: ['quarters', 'qtr', 'qtrs'],
    year: ['years', 'y', 'yr', 'yrs'],
  }).flatMap(([part, aliases]) => aliases.map(alias => [alias, part]))
);

/**
 * Dialect of cubes whose data source is Cube Store: the Postgres dialect of Cube Store, which
 * `CubeStoreDriver` turns on for data sources. It differs from Postgres where the engine
 * lacks a function or a type. `CubeStoreQuery` is the dialect of queries to pre-aggregations.
 */
export class CubeStoreSourceQuery extends PostgresQuery {
  /**
   * Unlike `CONVERT_TZ` with the current offset, takes daylight saving time of each value into account.
   * Casts to microseconds, as nanoseconds don't fit dates after 2262.
   */
  public override convertTz(field: string) {
    const utc = `arrow_cast(${field}, 'Timestamp(Microsecond, Some("UTC"))')`;
    return `to_local_time(arrow_cast(${utc}, 'Timestamp(Microsecond, Some("${this.timezone}"))'))`;
  }

  /**
   * Not `timestamptz`, which Cube Store v1.8 fails to compare with a column without a time zone
   */
  public override timeStampCast(value: string) {
    return this.dateTimeCast(value);
  }

  /**
   * Cube Store can't multiply an interval, as the Postgres expression does
   */
  public override dateBin(interval: string, source: string, origin: string): string {
    const parsed = parseSqlInterval(interval);
    const firstDayTimeUnit = SQL_INTERVAL_UNITS.indexOf('week');
    const [months, dayTime] = [SQL_INTERVAL_UNITS.slice(0, firstDayTimeUnit), SQL_INTERVAL_UNITS.slice(firstDayTimeUnit)]
      .map(units => units.some(unit => parsed[unit]));

    if (months && dayTime) {
      throw new Error(`Cannot transform interval expression "${interval}" to CubeStore dialect`);
    }

    return `DATE_BIN(INTERVAL ${this.intervalString(interval)}, ${this.dateTimeCast(source)}, ${this.dateTimeCast(`'${origin}'`)})`;
  }

  /**
   * Cube Store can't join `VALUES` with a table, and overflows its stack on a thousand of `UNION ALL` with casts
   */
  public override seriesSql(timeDimension: BaseTimeDimension) {
    return timeDimension.timeSeries().map(
      ([from, to]) => `SELECT to_timestamp('${from}') AS "date_from", to_timestamp('${to}') AS "date_to"`
    ).join(' UNION ALL ');
  }

  /**
   * The cast lets it count values of types `APPROX_DISTINCT` doesn't take, such as doubles and timestamps
   */
  public override countDistinctApprox(sql: string) {
    return `APPROX_DISTINCT(CAST(${sql} AS VARCHAR))`;
  }

  public override hllInit(sql: string) {
    return `approx_set(CAST(${sql} AS VARCHAR))`;
  }

  public override hllMerge(sql: string) {
    return `cardinality(merge(${sql}))`;
  }

  public override hllMergeOnly(sql: string) {
    return `merge(${sql})`;
  }

  protected override unionFullKeyAggregateEnabled(): boolean {
    return getEnv('tesseractCubeStoreUnionFullKeyAggregate');
  }

  public override sqlTemplates() {
    const templates = super.sqlTemplates();
    applyCubeStoreEngineTemplates(templates);
    // Midnight timestamps, as Cube Store can't return values of type DATE. Cast to text, they are
    // dates again, without the time. The template has no type of `expr`, so it looks for a single
    // date, and leaves dates inside of other expressions as they are
    const midnight = 'DATE_TRUNC(\'day\', ';
    const [dateStart, dateEnd] = [`${midnight}CAST(`, ' AS DATE))'];
    templates.expressions.cast = `{% if data_type == 'DATE' %}${dateStart}{{ expr }}${dateEnd}` +
      `{% elif data_type == 'TEXT' and expr is startingwith("${dateStart}") and expr is endingwith("${dateEnd}") ` +
      `and "${dateStart}" not in expr[1:] and "${dateEnd}" not in expr[:-1] %}` +
      `CAST({{ expr[${midnight.length}:-1] }} AS TEXT)` +
      '{% else %}CAST({{ expr }} AS {{ data_type }}){% endif %}';
    templates.functions.DATE = `${dateStart}{{ args_concat }}${dateEnd}`;
    templates.functions.CURRENTDATE = `${dateStart}NOW()${dateEnd}`;
    // Cube Store v1.8 fails to combine a timestamp with a time zone with a column without one
    templates.functions.NOW = 'CAST(NOW() AS TIMESTAMP)';
    templates.functions.UTCTIMESTAMP = templates.functions.NOW;
    // DATEADD is being rewritten to DATE_ADD, which has no quarters
    templates.functions.DATE_ADD = '({{ args[0] }} + INTERVAL \'{{ interval }} {{ date_part }}\')';
    // Boundaries crossed, as in Redshift and Snowflake. Subtracting timestamps gives a duration
    // that Cube Store can't return, so the difference is computed on numbers
    templates.functions.DATEDIFF = `{% set aliases = ${JSON.stringify(DATE_PART_ALIASES)} %}` +
      '{% set part = aliases[date_part | lower] or date_part | lower %}' +
      '{% if part in [\'year\', \'quarter\', \'month\'] %}' +
      '{% set per_year = 1 if part == \'year\' else 4 if part == \'quarter\' else 12 %}' +
      'CAST((DATE_PART(\'year\', {{ args[2] }}) - DATE_PART(\'year\', {{ args[1] }})) * {{ per_year }}' +
      '{% if part != \'year\' %} + DATE_PART(\'{{ part }}\', {{ args[2] }}) - DATE_PART(\'{{ part }}\', {{ args[1] }}){% endif %}' +
      ' AS BIGINT)' +
      '{% else %}' +
      '{% set seconds = {\'week\': 604800, \'day\': 86400, \'hour\': 3600, \'minute\': 60, \'millisecond\': \'0.001\', \'microsecond\': \'0.000001\'}[part] or 1 %}' +
      // DATE_TRUNC names an unknown part in its error
      'CAST(ROUND((DATE_PART(\'epoch\', DATE_TRUNC(\'{{ part }}\', {{ args[2] }})) - ' +
      'DATE_PART(\'epoch\', DATE_TRUNC(\'{{ part }}\', {{ args[1] }}))) / {{ seconds }}) AS BIGINT)' +
      '{% endif %}';
    templates.functions.APPROXDISTINCT = 'APPROX_DISTINCT(CAST({{ args_concat }} AS VARCHAR))';
    templates.statements.generated_time_series_select = 'SELECT {{ date_from }} AS "date_from",\n' +
      '{{ date_to }} AS "date_to"\n' +
      'FROM (\n' +
      '  SELECT UNNEST(GENERATE_SERIES(to_timestamp({{ start }}), to_timestamp({{ end }}), INTERVAL {{ granularity }})) AS "d"\n' +
      ') AS "series"';
    templates.statements.generated_time_series_with_cte_range_source = 'SELECT "d" AS "date_from",\n' +
      '"d" + INTERVAL {{ granularity }} - INTERVAL \'1 millisecond\' AS "date_to"\n' +
      'FROM (\n' +
      '  SELECT UNNEST(GENERATE_SERIES({{ min_name }}, {{ max_name }}, INTERVAL {{ granularity }})) AS "d"\n' +
      '  FROM {{ range_source }}\n' +
      ') AS "series"';
    return templates;
  }
}
