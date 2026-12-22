import moment from 'moment-timezone';
import { escapeIdentifierMySql, parseSqlInterval, getEnv, SQL_INTERVAL_UNITS } from '@cubejs-backend/shared';
import { BaseQuery, type BaseQueryOptions, type DateJoinConditionFn } from './BaseQuery';
import type { Compilers } from '../compiler/PrepareCompiler';
import { BaseFilter } from './BaseFilter';
import type { FilterToWhere, QueryFilterTreeItem } from './QueryTypes';
import type { PreAggregationForQuery } from './PreAggregations';
import type { FixedRollingWindow } from '../compiler/CubeEvaluator';
import { BaseMeasure } from './BaseMeasure';
import { BaseTimeDimension } from './BaseTimeDimension';

type ParsedInterval = ReturnType<typeof parseSqlInterval>;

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

class CubeStoreFilter extends BaseFilter {
  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '%' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? '%' : '';
    return `${column}${not ? ' NOT' : ''} ILIKE CONCAT('${p}', ${this.allocateParam(param)}, '${s}')`;
  }
}

export class CubeStoreQuery extends BaseQuery {
  protected readonly cubeStoreRollingWindowJoin: boolean;

  public constructor(compilers: Compilers, options: BaseQueryOptions) {
    super(compilers, options);
    this.cubeStoreRollingWindowJoin = getEnv('cubeStoreRollingWindowJoin');
  }

  public newFilter(filter: QueryFilterTreeItem) {
    return new CubeStoreFilter(this, filter);
  }

  public convertTz(field: string) {
    return `CONVERT_TZ(${field}, '${moment().tz(this.timezone).format('Z')}')`;
  }

  public timeStampParam() {
    return 'to_timestamp(?)';
  }

  public timeStampCast(value: string) {
    return `CAST(${value} as TIMESTAMP)`;
  }

  public timestampFormat() {
    return 'YYYY-MM-DDTHH:mm:ss.SSS';
  }

  public dateTimeCast(value: string) {
    return `to_timestamp(${value})`;
  }

  public subtractInterval(date: string, interval: string) {
    if (this.cubeStoreRollingWindowJoin) {
      return super.subtractInterval(date, interval);
    }
    return `DATE_SUB(${date}, INTERVAL ${this.formatInterval(interval)})`;
  }

  public addInterval(date: string, interval: string) {
    if (this.cubeStoreRollingWindowJoin) {
      return super.addInterval(date, interval);
    }
    return `DATE_ADD(${date}, INTERVAL ${this.formatInterval(interval)})`;
  }

  public override intervalString(interval: string): string {
    const intervalParsed = parseSqlInterval(interval);
    if (!intervalParsed.quarter) {
      return super.intervalString(interval);
    }

    const parts = Object.entries(this.quartersAsMonths(intervalParsed));
    return `'${parts.map(([unit, value]) => `${value} ${unit}`).join(' ')}'`;
  }

  /**
   * CubeStore (DataFusion) has no quarter interval unit. The legacy planner keeps failing on one:
   * it computes no granularity for a quarter window, so the window's totals would be wrong.
   */
  protected quartersAsMonths(interval: ParsedInterval): ParsedInterval {
    const { quarter, ...rest } = interval;
    if (!quarter || !this.useNativeSqlPlanner) {
      return interval;
    }
    return { ...rest, month: (rest.month ?? 0) + quarter * 3 };
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    return `date_trunc('${GRANULARITY_TO_INTERVAL[granularity]}', ${dimension})`;
  }

  // Temporary workaround to avoid checking for multistage in CubeStoreQuery, since that could lead to errors when HLL functions are present in the query.
  public neverUseSqlPlannerPreaggregation() {
    return true;
  }

  /**
   * Returns sql for source expression floored to timestamps aligned with
   * intervals relative to origin timestamp point.
   */
  public dateBin(interval: string, source: string, origin: string): string {
    const intervalParsed = parseSqlInterval(interval);
    const months = SQL_INTERVAL_UNITS.slice(0, SQL_INTERVAL_UNITS.indexOf('week'));
    const hasMonths = months.some(unit => intervalParsed[unit]);
    const hasDayTime = SQL_INTERVAL_UNITS.slice(SQL_INTERVAL_UNITS.indexOf('week'))
      .some(unit => intervalParsed[unit]);

    // DATE_BIN mixes no month component with a day or time one, unlike DATE_ADD / DATE_SUB.
    if (hasMonths && hasDayTime) {
      throw new Error(`Cannot transform interval expression "${interval}" to CubeStore dialect`);
    }

    return `DATE_BIN(INTERVAL ${this.formatInterval(interval)}, ${this.dateTimeCast(source)}, ${this.dateTimeCast(`'${origin}'`)})`;
  }

  /**
   * The input interval with (possible) plural units, like "2 years", "3 months", "4 weeks", "5 days"...
   * will be converted to CubeStore (DataFusion) dialect.
   */
  private formatInterval(interval: string): string {
    const intervalParsed = this.quartersAsMonths(parseSqlInterval(interval));
    const parts = SQL_INTERVAL_UNITS
      .filter(unit => intervalParsed[unit])
      .map(unit => `${intervalParsed[unit]} ${unit.toUpperCase()}`);

    // Sub-second units have no representation here.
    if (!parts.length || parts.length !== Object.keys(intervalParsed).length) {
      throw new Error(`Cannot transform interval expression "${interval}" to CubeStore dialect`);
    }

    return `'${parts.join(' ')}'`;
  }

  public escapeColumnName(name: string) {
    return escapeIdentifierMySql(name);
  }

  public seriesSql(timeDimension: BaseTimeDimension) {
    return timeDimension.timeSeries().map(
      ([from, to]) => `select to_timestamp('${from}') date_from, to_timestamp('${to}') date_to`
    ).join(' UNION ALL ');
  }

  public concatStringsSql(strings: string[]) {
    return `CONCAT(${strings.join(', ')})`;
  }

  public unixTimestampSql() {
    return 'UNIX_TIMESTAMP()';
  }

  public wrapSegmentForDimensionSelect(sql: string) {
    return `IF(${sql}, 1, 0)`;
  }

  public hllMerge(sql: string) {
    return `merge(${sql})`;
  }

  public hllCardinalityMerge(sql: string) {
    return `cardinality(merge(${sql}))`;
  }

  public hllCardinality(sql: string) {
    return `cardinality(${sql})`;
  }

  public castToString(sql: string) {
    return `CAST(${sql} as VARCHAR)`;
  }

  public countDistinctApprox(sql: string) {
    // TODO: We should throw an error, but this gets called even when only `hllMerge` result is used.
    return `approx_distinct_is_unsupported_in_cubestore(${sql}))`;
  }

  public regularAndTimeSeriesRollupQuery(
    regularMeasures: BaseMeasure[],
    multipliedMeasures: BaseMeasure[],
    cumulativeMeasures: Array<[boolean, BaseMeasure]>,
    preAggregationForQuery: PreAggregationForQuery
  ) {
    const hasDateRange = this.timeDimensions.filter(d => !d.dateRange && d.granularity).length === 0;
    if ((this.cubeStoreRollingWindowJoin && hasDateRange) || !cumulativeMeasures.length) {
      return super.regularAndTimeSeriesRollupQuery(regularMeasures, multipliedMeasures, cumulativeMeasures, preAggregationForQuery);
    }
    const cumulativeMeasuresWithoutMultiplied = cumulativeMeasures.map(([_, measure]) => measure);
    const allMeasures = regularMeasures.concat(multipliedMeasures).concat(
      cumulativeMeasuresWithoutMultiplied
    );
    const timeDimension = this.timeDimensions.find(d => d.granularity || d.dateRange);
    const timeDimensionWithGranularity = timeDimension?.granularity ? timeDimension : null;
    const baseQueryAlias = this.cubeAlias('base');
    const maxRollingWindow = cumulativeMeasuresWithoutMultiplied
      .map(m => m.rollingWindowDefinition())
      .reduce((a, b) => this.maxRollingWindow(a, b));
    const commonDateCondition =
      this.rollingWindowDateJoinCondition(maxRollingWindow.trailing, maxRollingWindow.leading, maxRollingWindow.offset);
    const filters: FilterToWhere[] = [...this.segments, ...this.filters, ...(
      timeDimension?.dateRange && this.dateFromStartToEndConditionSql(
        commonDateCondition,
        true,
        true
      ) || []
    )];
    const rollupGranularity = this.preAggregations?.castGranularity(preAggregationForQuery.preAggregation.granularity) || 'day';
    const granularityOverride = timeDimensionWithGranularity &&
      cumulativeMeasuresWithoutMultiplied.reduce((a, b) => this.minGranularity(a, b.windowGranularity()), timeDimensionWithGranularity.granularity) || rollupGranularity;
    return this.evaluateSymbolSqlWithContext(
      () => this.overTimeSeriesSelectRollup(
        cumulativeMeasuresWithoutMultiplied,
        regularMeasures.concat(multipliedMeasures),
        this.evaluateSymbolSqlWithContext(() => this.preAggregations?.rollupPreAggregation(preAggregationForQuery, allMeasures, false, filters), {
          granularityOverride,
          overTimeSeriesAggregate: true
        }),
        baseQueryAlias,
        timeDimensionWithGranularity,
        preAggregationForQuery
      ),
      {
        wrapQuery: true,
        wrappedGranularity: timeDimension?.granularity || rollupGranularity,
        rollupGranularity: granularityOverride,
        topLevelMerge: false,
        renderedReference: timeDimension ? {
          [timeDimension.dimension]: timeDimension.cumulativeSelectColumns()[0]
        } : undefined
      }
    );
  }

  public overTimeSeriesSelectRollup(
    cumulativeMeasures: BaseMeasure[],
    otherMeasures: BaseMeasure[],
    baseQuery: string,
    baseQueryAlias: string,
    timeDimension: BaseTimeDimension | null,
    preAggregationForQuery: PreAggregationForQuery
  ) {
    const cumulativeDimensions = this.dimensions.map(s => s.cumulativeSelectColumns()).filter(c => !!c).join(', ');
    const partitionByClause = this.dimensions.length ? `PARTITION BY ${cumulativeDimensions}` : '';
    const groupByDimensionClause = otherMeasures.length && timeDimension ? ` GROUP BY DIMENSION ${timeDimension.dimensionSql()}` : '';
    const rollingWindowOrGroupByClause = timeDimension ?
      ` ROLLING_WINDOW DIMENSION ${timeDimension.aliasName()}${partitionByClause}${groupByDimensionClause} FROM ${this.timeGroupedColumn(timeDimension.granularity!, timeDimension.localDateTimeFromOrBuildRangeParam())} TO ${this.timeGroupedColumn(timeDimension.granularity!, timeDimension.localDateTimeToOrBuildRangeParam())} EVERY INTERVAL '1 ${timeDimension.granularity}'` :
      this.groupByClause();
    const forSelect = this.overTimeSeriesForSelectRollup(cumulativeMeasures, otherMeasures, timeDimension, preAggregationForQuery);
    return `SELECT ${forSelect} FROM (${baseQuery}) ${baseQueryAlias}${rollingWindowOrGroupByClause}`;
  }

  public toInterval(interval: string) {
    if (interval === 'unbounded') {
      return 'UNBOUNDED';
    } else {
      return `INTERVAL '${interval}'`;
    }
  }

  public maxRollingWindow(a: FixedRollingWindow, b: FixedRollingWindow): FixedRollingWindow {
    let trailing;
    if (a.trailing === 'unbounded' || b.trailing === 'unbounded') {
      trailing = 'unbounded';
    } else if (!a.trailing) {
      trailing = b.trailing;
    } else if (!b.trailing) {
      trailing = a.trailing;
    } else {
      trailing = this.parseSecondDuration(a.trailing) > this.parseSecondDuration(b.trailing) ? a.trailing : b.trailing;
    }

    let leading;
    if (a.leading === 'unbounded' || b.leading === 'unbounded') {
      leading = 'unbounded';
    } else if (!a.leading) {
      leading = b.leading;
    } else if (!b.leading) {
      leading = a.leading;
    } else {
      leading = this.parseSecondDuration(a.leading) > this.parseSecondDuration(b.leading) ? a.leading : b.leading;
    }

    if ((a.offset || 'end') !== (b.offset || 'end')) {
      // TODO introduce virtual 'both' offset and return it if max receives 'start' and 'end'
      throw new Error('Mixed offset rolling window querying is not supported');
    }

    return {
      trailing,
      leading,
      offset: a.offset
    };
  }

  public overTimeSeriesForSelectRollup(
    cumulativeMeasures: BaseMeasure[],
    otherMeasures: BaseMeasure[],
    timeDimension: BaseTimeDimension | null,
    preAggregationForQuery: PreAggregationForQuery
  ) {
    const rollupMeasures = this.preAggregations.rollupMeasures(preAggregationForQuery);
    const renderedReference = rollupMeasures.map(measure => {
      const m = this.newMeasure(measure);
      const renderSql = () => {
        if (timeDimension && m.isCumulative()) {
          const measureSql = m.cumulativeMeasureSql();
          const rollingWindow = m.rollingWindowDefinition();
          const preceding = rollingWindow.trailing ? `${this.toInterval(rollingWindow.trailing)} PRECEDING` : '';
          const following = rollingWindow.leading ? `${this.toInterval(rollingWindow.leading)} FOLLOWING` : '';
          const offset = ` OFFSET ${rollingWindow.offset || 'end'}`;
          const rollingMeasure = `ROLLING(${measureSql} ${preceding && following ? 'RANGE BETWEEN ' : 'RANGE '}${preceding}${preceding && following ? ' AND ' : ''}${following}${offset})`;
          return this.topAggregateWrap(m.measureDefinition(), rollingMeasure);
        } else {
          const conditionFn = m.isCumulative() ? this.dateFromStartToEndConditionSql(
            m.dateJoinCondition() as [BaseTimeDimension, DateJoinConditionFn][],
            true,
            true
          )[0] : timeDimension;
          return this.evaluateSymbolSqlWithContext(
            () => {
              const aliasName = m.aliasName();
              return this.aggregateOnGroupedColumn(
                m.measureDefinition(),
                aliasName,
                true,
                m.measure
              );
            },
            {
              cumulativeMeasureFilters: { [m.measure]: conditionFn }
            }
          );
        }
      };

      return {
        [measure]: renderSql()
      };
    }).reduce((a, b) => ({ ...a, ...b }), {});
    return this.evaluateSymbolSqlWithContext(
      () => this.dimensions.concat(this.timeDimensions.filter(d => d.granularity)).map(s => s.cumulativeSelectColumns()).concat(
        this.measures.map(m => m.selectColumns())
      ).filter(c => !!c)
        .join(', '),
      {
        renderedReference
      }
    );
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    templates.statements.time_series_select = '{% for time_item in seria  %}' +
    'select to_timestamp(\'{{ time_item[0] }}\') date_from, to_timestamp(\'{{ time_item[1] }}\') date_to \n' +
    '{% if not loop.last %} UNION ALL\n{% endif %}' +
    '{% endfor %}';
    templates.operators.is_not_distinct_from = 'IS NOT DISTINCT FROM';
    templates.expressions.wrap_segment_select = 'IF({{ expr }}, 1, 0)';
    templates.expressions.wrap_segment_filter = '{{ expr }} = 1';
    // CONCAT rather than `||`: Cube Store before v1.6 rejects `||` with "Unsupported SQL binary
    // operator StringConcat", and a deployment may run an older Cube Store than its Cube API.
    // Matches what the legacy planner emits (`concatStringsSql`, `CubeStoreFilter.likeIgnoreCase`).
    // ILIKE is already case-insensitive in Cube Store, so the value isn't wrapped in LOWER.
    templates.expressions.concat_strings = 'CONCAT({{ strings | join(\', \' ) }})';
    templates.filters.like_pattern = 'CONCAT({% if start_wild %}\'%\'{% else %}\'\'{% endif %}, {{ value }}, {% if end_wild %}\'%\'{% else %}\'\'{% endif %})';
    // CubeStore has no native FULL OUTER JOIN (it is emulated via LEFT JOIN chains), and its
    // distributed join executor assumes the left-most table is the split root, so RIGHT/FULL
    // across partitioned tables is unsafe. Don't push those join types down to CubeStore.
    delete templates.join_types.full;
    delete templates.join_types.right;
    templates.functions.SPLITPART = 'SPLIT_PART({{ args_concat }})';
    delete templates.functions.WIDTH_BUCKET;
    // Multi-stage results are combined as UNION ALL + GROUP BY instead of a keys
    // grid LEFT JOINed to every measure subquery: CTEs are inlined, so the grid
    // would read each of them twice. A bare NULL unifies with any column type.
    templates.tesseract.full_key_aggregate_union_null = 'NULL';
    return templates;
  }

  protected override unionFullKeyAggregateEnabled(): boolean {
    return getEnv('tesseractCubeStoreUnionFullKeyAggregate');
  }
}
