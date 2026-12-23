import R from 'ramda';
import moment from 'moment-timezone';

import { getEnv, QueryAlias, parseSqlInterval } from '@cubejs-backend/shared';
import { BaseQuery, type BaseQueryOptions } from './BaseQuery';
import type { Compilers } from '../compiler/PrepareCompiler';
import { BaseFilter } from './BaseFilter';
import type { QueryFilterTreeItem, QueryMember } from './QueryTypes';
import type { EvaluatedPreAggregationDefinition } from './PreAggregations';
import { BaseSegment } from './BaseSegment';
import { BaseMeasure } from './BaseMeasure';
import { BaseTimeDimension } from './BaseTimeDimension';
import { ParamAllocator } from './ParamAllocator';
import { resolveWindowsTimezone } from './windows-iana';

const abbrs: Record<string, string> = {
  EST: 'Eastern Standard Time',
  EDT: 'Eastern Standard Time',
  CST: 'Central Standard Time',
  CDT: 'Central Standard Time',
  MST: 'Mountain Standard Time',
  MDT: 'Mountain Standard Time',
  PST: 'Pacific Standard Time',
  PDT: 'Pacific Standard Time',
};

moment.fn.zoneName = () => {
  // @ts-ignore
  const abbr = this.zoneAbbr();
  return abbrs[abbr] || abbr;
};

class MssqlParamAllocator extends ParamAllocator {
  public paramPlaceHolder(paramIndex: number) {
    return `@_${paramIndex + 1}`;
  }
}

const GRANULARITY_TO_INTERVAL: Record<string, (date: string) => string> = {
  day: (date) => `dateadd(day, DATEDIFF(day, 0, ${date}), 0)`,
  // DATEDIFF(week) counts Sunday boundaries, so count whole days from a Monday instead. 1753-01-01 is the
  // DATETIME lower bound, keeping the difference non-negative so integer division floors.
  week: (date) => `dateadd(day, DATEDIFF(day, '17530101', ${date}) / 7 * 7, '17530101')`,
  hour: (date) => `dateadd(hour, DATEDIFF(hour, 0, ${date}), 0)`,
  minute: (date) => `dateadd(minute, DATEDIFF(minute, 0, ${date}), 0)`,
  second: (date) => `CAST(FORMAT(${date}, 'yyyy-MM-ddTHH:mm:ss.000') AS DATETIME2)`, // until SQL 2016, this causes an int overflow; in SQL 2016 these calls can be changed to DATEDIFF_BIG
  month: (date) => `dateadd(month, DATEDIFF(month, 0, ${date}), 0)`,
  quarter: (date) => `dateadd(quarter, DATEDIFF(quarter, 0, ${date}), 0)`,
  year: (date) => `dateadd(year, DATEDIFF(year, 0, ${date}), 0)`,
};

class MssqlFilter extends BaseFilter {
  // noinspection JSMethodCanBeStatic
  public escapeWildcardChars(param: unknown) {
    return typeof param === 'string' ? param.replace(/([_%])/gi, '[$1]') : param;
  }

  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `LOWER(${column})${not ? ' NOT' : ''} LIKE CONCAT('${p}', LOWER(${this.allocateParam(param)}) , '${s}')`;
  }
}

class MssqlSegment extends BaseSegment {
  public filterToWhere(): string {
    const where = super.filterToWhere();

    const context = this.query.safeEvaluateSymbolContext();
    if (context.rollupQuery) {
      // Segment itself will be rendered as reference for rollupQuery
      // In MSSQL using just `WHERE (segment_column) AND (other_filter)` is incorrect, because
      // `segment_column` is not of boolean type, but of `BIT` type
      // Correct way to work with them is to use `WHERE segment_column = 1`
      // This relies on `wrapSegmentForDimensionSelect` mapping segment to a `BIT` data type
      return `${where} = 1`;
    }

    return where;
  }
}

export class MssqlQuery extends BaseQuery {
  protected readonly useNamedTimezones: boolean;

  public constructor(compilers: Compilers, options: BaseQueryOptions) {
    super(compilers, options);

    this.useNamedTimezones = getEnv('mssqlUseNamedTimezones', { dataSource: this.dataSource });
  }

  public newFilter(filter: QueryFilterTreeItem) {
    return new MssqlFilter(this, filter);
  }

  public newSegment(segment: QueryMember): BaseSegment {
    return new MssqlSegment(this, segment);
  }

  public castToString(sql: string) {
    return `CAST(${sql} as VARCHAR)`;
  }

  public concatStringsSql(strings: string[]) {
    return strings.join(' + ');
  }

  public convertTz(field: string) {
    if (this.useNamedTimezones) {
      const windowsTz = resolveWindowsTimezone(this.timezone);
      return `CAST(${field} AT TIME ZONE 'UTC' AT TIME ZONE '${windowsTz}' AS DATETIME2)`;
    }

    const offset = moment().tz(this.timezone).format('Z');

    // 1. Treating the field as UTC (add '+00:00' offset)
    // 2. Switch to target timezone offset
    // 3. Cast to DATETIME2 to get naive timestamp in target timezone
    return `CAST(SWITCHOFFSET(TODATETIMEOFFSET(${field}, '+00:00'), '${offset}') AS DATETIME2)`;
  }

  public timeStampCast(value: string) {
    return `CAST(${value} AS DATETIMEOFFSET)`;
  }

  public dateTimeCast(value: string) {
    return `CAST(${value} AS DATETIME2)`;
  }

  public timeGroupedColumn(granularity: string, dimension: string): string {
    return GRANULARITY_TO_INTERVAL[granularity](dimension);
  }

  /**
   * Returns SQL for source expression floored to timestamps aligned with
   * intervals relative to the origin timestamp point.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    // Both source and origin are now DATETIME2 in the query timezone (naive timestamps),
    // ensuring their in the same timezone context for correct date bin calculation.
    const originAligned = this.dateTimeCast(`'${origin}'`);
    const beginOfTime = this.dateTimeCast('DATEFROMPARTS(1970, 1, 1)');
    const timeUnit = this.diffTimeUnitForInterval(interval);
    // DATEDIFF counts unit boundaries crossed: one too many when the origin sits
    // later within its unit than the source does.
    const boundariesCrossed = `DATEDIFF(${timeUnit}, ${originAligned}, ${source})`;
    const wholeUnitsElapsed = `(${boundariesCrossed} -
          CASE WHEN DATEADD(${timeUnit}, ${boundariesCrossed}, ${originAligned}) > ${source} THEN 1 ELSE 0 END)`;

    // Need to explicitly cast one argument of floor to float to trigger correct sign logic
    return `DATEADD(${timeUnit},
        FLOOR(
          CAST(${wholeUnitsElapsed} AS FLOAT) /
          DATEDIFF(${timeUnit}, ${beginOfTime}, ${this.addInterval(beginOfTime, interval)})
        ) * DATEDIFF(${timeUnit}, ${beginOfTime}, ${this.addInterval(beginOfTime, interval)}),
        ${originAligned}
    )`;
  }

  public newParamAllocator(expressionParams?: unknown[]) {
    return new MssqlParamAllocator(expressionParams);
  }

  // TODO replace with limitOffsetClause override
  public groupByDimensionLimit() {
    // T-SQL requires FETCH NEXT to be greater than zero, so a zero row limit is
    // rendered as `TOP 0` by topLimit() instead, and OFFSET is redundant for it
    if (this.parsedRowLimit() === 0) {
      return '';
    }
    if (this.rowLimit) {
      return this.offset ? ` OFFSET ${parseInt(this.offset, 10)} ROWS FETCH NEXT ${parseInt(this.rowLimit, 10)} ROWS ONLY` : '';
    } else {
      return this.offset ? ` OFFSET ${parseInt(this.offset, 10)} ROWS` : '';
    }
  }

  public orderBy() {
    const orderBy = super.orderBy();
    // OFFSET/FETCH is only valid after ORDER BY, so an unordered offset gets a no-op order
    return !orderBy && this.offset && this.parsedRowLimit() !== 0 ? ' ORDER BY (SELECT NULL)' : orderBy;
  }

  public topLimit() {
    // Deliberately a strict null check: an explicit `rowLimit: null` means "no limit",
    // while an absent one keeps the historical TOP 10000 default below, since T-SQL has
    // no LIMIT clause to fall back on
    if (this.rowLimit === null) {
      return '';
    }
    const rowLimit = this.parsedRowLimit();
    // `TOP 0` is the only way to express an empty result in T-SQL, and it takes
    // precedence over the offset branch below: OFFSET without FETCH would return rows
    if (rowLimit === 0) {
      return ' TOP 0';
    }
    if (this.offset) {
      return '';
    }
    return ` TOP ${rowLimit ?? 10000}`;
  }

  /**
   * The legacy rollup query in `PreAggregations` renders no `topLimit()`, so a zero row
   * limit would otherwise emit no row-limiting clause there at all (groupByDimensionLimit()
   * cannot express it: FETCH NEXT must be >= 1 in T-SQL) and scan the whole rollup.
   * @override
   */
  public zeroRowLimitTopClause() {
    return this.parsedRowLimit() === 0 ? ' TOP 0' : '';
  }

  /**
   * Overrides `BaseQuery#groupByClause` method and returns `GROUP BY` clause
   * with the column names instead of column numeric sequences as MSSQL does
   * not support this format.
   * @returns {string}
   * @override
   */
  public groupByClause() {
    if (this.ungrouped) {
      return '';
    }
    const dimensionsForSelect = this.dimensionsForSelect();
    const dimensionColumns = R.flatten(
      dimensionsForSelect.map(s => s.selectColumns() && s.dimensionSql())
    ).filter(s => !!s);
    return dimensionColumns.length ? ` GROUP BY ${dimensionColumns.join(', ')}` : '';
  }

  /**
   * Overrides `BaseQuery#aggregateSubQueryGroupByClause` method and returns
   * `GROUP BY` clause for the "aggregating on top of sub-queries" uses cases.
   * @returns {string}
   * @override
   */
  public aggregateSubQueryGroupByClause() {
    const dimensionColumns = this.dimensionColumns(this.escapeColumnName(QueryAlias.AGG_SUB_QUERY_KEYS));
    return dimensionColumns.length ? ` GROUP BY ${dimensionColumns.join(', ')}` : '';
  }

  public overTimeSeriesSelect(
    cumulativeMeasures: BaseMeasure[],
    dateSeriesSql: string,
    baseQuery: string,
    dateJoinConditionSql: string,
    baseQueryAlias: string
  ) {
    // Group by time dimensions
    const timeDimensionsColumns: (string | null)[] = this.timeDimensions.map(
      (t) => `${t.dateSeriesAliasName()}.${this.escapeColumnName('date_from')}`
    );

    // Group by regular dimensions
    const dimensionColumns = R.flatten(
      this.dimensions.map(s => s.selectColumns() && s.dimensionSql() && s.aliasName())
    ).filter(s => !!s);

    // Combine time dimensions and regular dimensions for GROUP BY clause
    const allGroupByColumns = timeDimensionsColumns.concat(dimensionColumns);

    const forSelect = this.overTimeSeriesForSelect(cumulativeMeasures);
    return (
      `SELECT ${forSelect} FROM ${dateSeriesSql}` +
      ` LEFT JOIN (${baseQuery}) ${this.asSyntaxJoin} ${baseQueryAlias} ON ${dateJoinConditionSql}` +
      ` GROUP BY ${allGroupByColumns.join(', ')}`
    );
  }

  public nowTimestampSql() {
    return 'CURRENT_TIMESTAMP';
  }

  public unixTimestampSql() {
    // eslint-disable-next-line quotes
    return `DATEDIFF(SECOND,'1970-01-01', GETUTCDATE())`;
  }

  public preAggregationLoadSql(cube: string, preAggregation: EvaluatedPreAggregationDefinition, tableName: string) {
    const sqlAndParams = this.preAggregationSql(cube, preAggregation);
    return [`SELECT * INTO ${tableName} FROM (${sqlAndParams[0]}) AS PreAggregation`, sqlAndParams[1]];
  }

  public wrapSegmentForDimensionSelect(sql: string) {
    return `CAST((CASE WHEN ${sql} THEN 1 ELSE 0 END) AS BIT)`;
  }

  public seriesSql(timeDimension: BaseTimeDimension) {
    const values = timeDimension.timeSeries().map(([from, to]) => `('${from}', '${to}')`);
    return `SELECT ${this.dateTimeCast('date_from')} date_from, ${this.dateTimeCast(
      'date_to'
    )} date_to FROM (VALUES ${values}) ${this.asSyntaxTable} dates (date_from, date_to)`;
  }

  public subtractInterval(date: string, interval: string): string {
    const intervalParsed = parseSqlInterval(interval);
    let res = date;

    for (const [key, value] of Object.entries(intervalParsed)) {
      res = `DATEADD(${key}, ${value * -1}, ${res})`;
    }

    return res;
  }

  public addInterval(date: string, interval: string): string {
    const intervalParsed = parseSqlInterval(interval);
    let res = date;

    for (const [key, value] of Object.entries(intervalParsed)) {
      res = `DATEADD(${key}, ${value}, ${res})`;
    }

    return res;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    // One-argument trimming also works on SQL Server versions before 2017.
    templates.functions.TRIM = '{% if args[1] is defined %}TRIM({{ args[1] }} FROM {{ args[0] }}){% else %}LTRIM(RTRIM({{ args[0] }})){% endif %}';
    templates.functions.BTRIM = templates.functions.TRIM;
    templates.functions.APPROXDISTINCT = 'APPROX_COUNT_DISTINCT({{ args_concat }})';
    // INT tokens truncate float division. DECIMAL keeps fractional arithmetic and
    // INT's ten whole digits, avoiding ROUND overflow from minimally sized decimals.
    // Larger literals already infer NUMERIC; keep their precision and scale unchanged.
    templates.expressions.float_literal = '{% if is_int32 %}CAST({{ value }} AS DECIMAL(10, 0)){% else %}{{ value }}{% endif %}';
    templates.functions.LEAST = 'LEAST({{ args_concat }})';
    templates.functions.GREATEST = 'GREATEST({{ args_concat }})';
    templates.functions.UTCTIMESTAMP = 'GETUTCDATE()';
    templates.functions.STDDEV_SAMP = 'STDEV({{ args_concat }})';
    templates.functions.STDDEV_POP = 'STDEVP({{ args_concat }})';
    templates.functions.VAR_SAMP = 'VAR({{ args_concat }})';
    templates.functions.VAR_POP = 'VARP({{ args_concat }})';
    // MSSQL ROUND requires 2 arguments: ROUND(number, length)
    templates.functions.ROUND = 'ROUND({{ args_concat }}{% if args | length < 2 %}, 0{% endif %})';
    // DATEADD is being rewritten to DATE_ADD
    templates.functions.DATE_ADD = 'DATEADD({{ date_part }}, {{ interval }}, {{ args[0] }})';
    // NOTE: MSSQL does not support DISTINCT clause. No workaround is available
    delete templates.functions.STRING_AGG;
    // PERCENTILE_CONT works but requires PARTITION BY
    delete templates.functions.PERCENTILECONT;
    delete templates.functions.WIDTH_BUCKET;
    // T-SQL has every other SQL:2003 window function, but no NTH_VALUE
    delete templates.functions.NTH_VALUE;
    templates.expressions.like = '{{ expr }} {% if negated %}NOT {% endif %}LIKE {{ pattern }}{% if default_escape %} ESCAPE \'\\\'{% endif %}';
    delete templates.expressions.ilike;
    // DATEPART returns INT where PostgreSQL's EXTRACT returns NUMERIC, hence the casts. Time parts
    // need a DATETIME2 operand to work on a DATE. Adding @@DATEFIRST makes Sunday 0 as DOW does.
    // Other date parts stay as EXTRACT, so SQL Server rejects them
    templates.expressions.extract =
      '{% if date_part in [\'year\', \'quarter\', \'month\', \'week\', \'day\', \'doy\'] %}CAST(DATEPART(' +
      '{% if date_part == \'week\' %}ISO_WEEK{% elif date_part == \'doy\' %}DAYOFYEAR{% else %}{{ date_part }}{% endif %}' +
      ', {{ expr }}) AS DECIMAL(10, 0))' +
      '{% elif date_part in [\'hour\', \'minute\'] %}CAST(DATEPART({{ date_part }}, CAST({{ expr }} AS DATETIME2)) AS DECIMAL(10, 0))' +
      '{% elif date_part == \'dow\' %}CAST((DATEPART(WEEKDAY, {{ expr }}) + @@DATEFIRST - 1) % 7 AS DECIMAL(10, 0))' +
      '{% elif date_part == \'second\' %}(DATEPART(SECOND, CAST({{ expr }} AS DATETIME2)) + DATEPART(MICROSECOND, CAST({{ expr }} AS DATETIME2)) / 1000000.0)' +
      '{% elif date_part == \'epoch\' %}(DATEDIFF_BIG(MICROSECOND, \'19700101\', {{ expr }}) / 1000000.0)' +
      '{% else %}EXTRACT({{ date_part }} FROM {{ expr }}){% endif %}';
    // T-SQL can't subtract DATETIME2 values, so EXTRACT(EPOCH FROM (a - b)) needs its own form
    templates.expressions.extract_epoch_diff = '(DATEDIFF_BIG(MICROSECOND, {{ right }}, {{ left }}) / 1000000.0)';
    // Makes cubesql post-process a date part over timestamp + or -, which T-SQL can't compute
    templates.expressions.extract_no_interval_operand = 'true';
    // MSSQL uses + for string concatenation instead of ||
    templates.expressions.concat_strings = '{{ strings | join(\' + \' ) }}';
    // NOTE: this template contains a comma; two order expressions are being generated
    templates.expressions.sort = 'CASE WHEN {{ expr }} IS NULL THEN 1 ELSE 0 END {% if nulls_first %}DESC{% else %}ASC{% endif %}, {{ expr }} {% if asc %}ASC{% else %}DESC{% endif %}';
    // Timestamp constants arrive as ISO-8601 UTC strings ('2021-01-01T00:00:00.000Z');
    // CONVERT style 127 is defined as exactly this format (yyyy-mm-ddThh:mi:ss.mmmZ,
    // "ISO8601 with time zone Z"). The base template renders the value bare, which is
    // invalid T-SQL syntax
    templates.expressions.timestamp_literal = 'CONVERT(DATETIME2, \'{{ value }}\', 127)';
    templates.types.string = 'VARCHAR';
    templates.types.boolean = 'BIT';
    templates.expressions.true = 'CAST(1 AS BIT)';
    templates.expressions.false = 'CAST(0 AS BIT)';
    // SQL API expressions distinguish stored BIT values from SQL predicates.
    // Keep UNKNOWN when a predicate is projected or used as a scalar operand.
    templates.expressions.scalar_to_predicate = '({{ expr }} = CAST(1 AS BIT))';
    templates.expressions.predicate_to_scalar = 'CAST(CASE WHEN {{ expr }} THEN 1 WHEN NOT ({{ expr }}) THEN 0 ELSE NULL END AS BIT)';
    templates.types.integer = 'INT';
    templates.types.float = 'FLOAT(24)';
    templates.types.double = 'FLOAT(53)';
    templates.types.timestamp = 'DATETIME2';
    delete templates.types.interval;
    templates.types.binary = 'VARBINARY';
    templates.params.param = '@_{{ param_index + 1 }}';
    // MSSQL does not support ordinal GROUP BY (GROUP BY 1, 2), must use expressions
    templates.statements.group_by_exprs = '{{ group_by | map(attribute=\'expr\') | join(\', \') }}';
    // MSSQL does not support ordinal ORDER BY (ORDER BY 1, 2), must use expressions
    templates.expressions.order_by = '{{ expr }} {% if asc %}ASC{% else %}DESC{% endif %}';
    // MSSQL uses CAST(...AS DATETIME2) instead of ::timestamp
    templates.statements.time_series_select = 'SELECT CAST(date_from AS DATETIME2) AS "date_from",\n' +
      'CAST(date_to AS DATETIME2) AS "date_to" \n' +
      'FROM(\n' +
      '    VALUES ' +
      '{% for time_item in seria  %}' +
      '(\'{{ time_item[0] }}\', \'{{ time_item[1] }}\')' +
      '{% if not loop.last %}, {% endif %}' +
      '{% endfor %}' +
      ') AS dates (date_from, date_to)';
    // MSSQL uses recursive CTE for time series generation.
    // The template body becomes content of the series CTE, so it
    // self-references that CTE (`series_name`) for recursion.
    templates.statements.generated_time_series_select =
      'SELECT CAST({{ start }} AS DATETIME2) AS date_from,\n' +
      '       DATEADD(MILLISECOND, -1, DATEADD({{ minimal_time_unit }}, 1, CAST({{ start }} AS DATETIME2))) AS date_to\n' +
      'UNION ALL\n' +
      'SELECT DATEADD({{ minimal_time_unit }}, 1, date_from),\n' +
      '       DATEADD(MILLISECOND, -1, DATEADD({{ minimal_time_unit }}, 1, DATEADD({{ minimal_time_unit }}, 1, date_from)))\n' +
      'FROM {{ series_name }}\n' +
      'WHERE DATEADD({{ minimal_time_unit }}, 1, date_from) <= CAST({{ end }} AS DATETIME2)';

    templates.statements.generated_time_series_with_cte_range_source =
      'SELECT {{ range_source }}.{{ min_name }} AS date_from,\n' +
      '       DATEADD(MILLISECOND, -1, DATEADD({{ minimal_time_unit }}, 1, {{ range_source }}.{{ min_name }})) AS date_to,\n' +
      '       {{ range_source }}.{{ max_name }} AS max_date\n' +
      'FROM {{ range_source }}\n' +
      'UNION ALL\n' +
      'SELECT DATEADD({{ minimal_time_unit }}, 1, date_from),\n' +
      '       DATEADD(MILLISECOND, -1, DATEADD({{ minimal_time_unit }}, 1, DATEADD({{ minimal_time_unit }}, 1, date_from))),\n' +
      '       max_date\n' +
      'FROM {{ series_name }}\n' +
      'WHERE DATEADD({{ minimal_time_unit }}, 1, date_from) <= max_date';

    // MSSQL uses OFFSET/FETCH instead of LIMIT/OFFSET
    // T-SQL has no default LIKE escape character, so the escaping the planner
    // applies to the value (see BaseQuery's `like_escape_char`) only takes
    // effect with an explicit clause. It goes on the predicate rather than in
    // `like_pattern` because the pattern is wrapped in LOWER(...) here.
    templates.tesseract.ilike = 'LOWER({{ expr }}) {% if negated %}NOT {% endif %}LIKE LOWER({{ pattern }}) ESCAPE \'\\\'';
    templates.filters.like_pattern = 'CONCAT({% if start_wild %}\'%\'{% else %}\'\'{% endif %}, LOWER({{ value }}), {% if end_wild %}\'%\'{% else %}\'\'{% endif %})';
    templates.statements.select = '{% if ctes %} WITH \n' +
      '{{ ctes | join(\',\n\') }}\n' +
      '{% endif %}' +
      // T-SQL clause order is SELECT [ALL | DISTINCT] [TOP (expr)], so DISTINCT has to come
      // first: `SELECT TOP 0 DISTINCT ...` is a syntax error. A param limit (a string
      // placeholder) needs the parenthesized `TOP (@_1)` form.
      'SELECT {% if distinct %}DISTINCT {% endif %}{% if limit is not none and ((not order_by and not offset) or limit == 0) %}TOP {% if limit is string %}({{ limit }}){% else %}{{ limit }}{% endif %} {% endif %}' +
      '{{ select_concat | map(attribute=\'aliased\') | join(\', \') }} {% if from %}\n' +
      'FROM (\n' +
      '{{ from | indent(2, true) }}\n' +
      ') AS {{ from_alias }}{% elif from_prepared %}\n' +
      'FROM {{ from_prepared }}' +
      '{% endif %}' +
      '{% for join in joins %}\n{{ join }}{% endfor %}' +
      '{% if filter %}\nWHERE {{ filter }}{% endif %}' +
      '{% if group_by %}\nGROUP BY {{ group_by }}{% endif %}' +
      '{% if having %}\nHAVING {{ having }}{% endif %}' +
      // OFFSET/FETCH is only valid after ORDER BY, so an unordered offset gets a no-op order
      '{% if order_by or (offset and limit != 0) %}\nORDER BY {% if order_by %}{{ order_by | map(attribute=\'expr\') | join(\', \') }}{% else %}(SELECT NULL){% endif %}' +
      // `limit` may be a param placeholder string, so don't guard with `limit | int`:
      // `none | int` is 0 and would drop the 2147483647 fallback below
      '{% if limit != 0 %}\nOFFSET {% if offset is not none %}{{ offset }}{% else %}0{% endif %} ROWS' +
      '\nFETCH NEXT {% if limit is not none %}{{ limit }}{% else %}2147483647{% endif %} ROWS ONLY{% endif %}{% endif %}' +
      '{% if ctes %}\nOPTION (MAXRECURSION 0){% endif %}';
    // T-SQL has no LIMIT, and neither TOP nor OFFSET/FETCH can be attached to a set
    // operation directly (OFFSET/FETCH also requires an ORDER BY), so a bounded set
    // operation is read through a derived table.
    templates.statements.union = '{% if limit is not none %}SELECT TOP {{ limit }} * FROM (\n{% endif %}' +
      '{% for query in queries %}(\n' +
      '{{ query | indent(2, true) }}\n' +
      ')' +
      '{% if not loop.last %}\nUNION {% if not distinct %}ALL {% endif %}{% endif %}' +
      '{% endfor %}' +
      '{% if limit is not none %}\n) AS union_result{% endif %}';
    // MSSQL has no boolean type — a segment projected as a dimension must be a BIT.
    templates.expressions.wrap_segment_select = 'CAST((CASE WHEN {{ expr }} THEN 1 ELSE 0 END) AS BIT)';
    // Reading a segment back from a pre-aggregation: it is a stored BIT column,
    // which MSSQL can't use as a bare predicate, so compare it explicitly.
    templates.expressions.wrap_segment_filter = '{{ expr }} = 1';
    return templates;
  }
}
