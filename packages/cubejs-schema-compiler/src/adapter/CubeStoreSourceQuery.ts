import { CubeStoreQuery } from './CubeStoreQuery';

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
 * Dialect of cubes whose data source is Cube Store. `CubeStoreQuery` is the dialect of queries to
 * pre-aggregations, which have their time dimensions already converted to the query time zone and
 * their approximate distinct counts stored as HLL sketches.
 */
export class CubeStoreSourceQuery extends CubeStoreQuery {
  /**
   * Unlike `CONVERT_TZ` with the current offset, takes daylight saving time of each value into account.
   * Casts to microseconds, as nanoseconds don't fit dates after 2262.
   */
  public override convertTz(field: string) {
    const utc = `arrow_cast(${field}, 'Timestamp(Microsecond, Some("UTC"))')`;
    return `to_local_time(arrow_cast(${utc}, 'Timestamp(Microsecond, Some("${this.timezone}"))'))`;
  }

  public override subtractInterval(date: string, interval: string) {
    return `${date} - INTERVAL ${this.intervalString(interval)}`;
  }

  public override addInterval(date: string, interval: string) {
    return `${date} + INTERVAL ${this.intervalString(interval)}`;
  }

  public override neverUseSqlPlannerPreaggregation() {
    return false;
  }

  public override supportGeneratedSeriesForCustomTd() {
    return true;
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

  /**
   * Has more templates than `CubeStoreQuery`, which leaves what Cube Store before v1.6 fails on
   * out: a deployment may keep its pre-aggregations in a Cube Store older than its Cube API.
   */
  public override sqlTemplates() {
    const templates = super.sqlTemplates();
    // Midnight timestamps, as Cube Store can't return values of type DATE. Cast to text, they are
    // dates again, without the time. The template has no type of `expr`, so it looks for a single
    // date, and leaves dates inside of other expressions as they are
    const midnight = 'DATE_TRUNC(\'day\', ';
    const [dateStart, dateEnd] = [`${midnight}CAST(`, ' AS DATE))'];
    templates.expressions.cast = `{% if data_type == 'DATE' %}${dateStart}{{ expr }}${dateEnd}` +
      `{% elif data_type == 'VARCHAR' and expr is startingwith("${dateStart}") and expr is endingwith("${dateEnd}") ` +
      `and "${dateStart}" not in expr[1:] and "${dateEnd}" not in expr[:-1] %}` +
      `CAST({{ expr[${midnight.length}:-1] }} AS VARCHAR)` +
      '{% else %}CAST({{ expr }} AS {{ data_type }}){% endif %}';
    templates.functions.DATE = `${dateStart}{{ args_concat }}${dateEnd}`;
    templates.functions.CURRENTDATE = `${dateStart}NOW()${dateEnd}`;
    templates.functions.DATETRUNC = 'DATE_TRUNC({{ args_concat }})';
    templates.functions.DATEPART = 'DATE_PART({{ args_concat }})';
    templates.functions.LEAST = 'LEAST({{ args_concat }})';
    templates.functions.GREATEST = 'GREATEST({{ args_concat }})';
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
    templates.expressions.extract = 'EXTRACT({{ date_part }} FROM {{ expr }})';
    templates.expressions.interval = 'INTERVAL \'{{ interval }}\'';
    templates.types.string = 'VARCHAR';
    // Cube Store can't return 8-bit integers
    templates.types.tinyint = 'SMALLINT';
    templates.types.binary = 'BYTEA';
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
