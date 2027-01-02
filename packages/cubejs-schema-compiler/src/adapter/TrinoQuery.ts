import { getEnv } from '@cubejs-backend/shared';
import { PrestodbQuery } from './PrestodbQuery';

export class TrinoQuery extends PrestodbQuery {
  // `from_iso8601_timestamp` cuts a value to milliseconds, so a partition that ends at
  // `23:59:59.999999` would miss the rows in its last millisecond. The `_nanos` variant has
  // precision 9, and a `timestamp(6) with time zone` column, as in Iceberg, would be cast up to it
  // and lose partition pruning, so the value is cast down to the precision of the bounds.
  public override timeStampParam() {
    return this.timeStampCast('?');
  }

  public override timeStampCast(value: string) {
    return `CAST(from_iso8601_timestamp_nanos(${value}) AS TIMESTAMP(6) WITH TIME ZONE)`;
  }

  public override partitionBoundPrecision(): number {
    return 6;
  }

  // Tables built before date range bounds kept microseconds keep their names
  public override preAggregationStructureVersionSql(sql: string): string {
    return sql.replace(
      /CAST\(from_iso8601_timestamp_nanos\(([^()]*)\) AS TIMESTAMP\(6\) WITH TIME ZONE\)/g,
      'from_iso8601_timestamp($1)'
    );
  }

  // Trino doesn't require odd prestodb manual datetime offset calculations
  // as it uses mature timestamps models
  public override convertTz(field: string) {
    return this.timezone ? `CAST((${this.promoteDateToTimestamp(field)} AT TIME ZONE '${this.timezone}') AS TIMESTAMP)` : field;
  }

  public override sqlTemplates() {
    const templates = super.sqlTemplates();
    // Multi-stage results are combined as UNION ALL + GROUP BY: Trino inlines CTEs, so
    // a keys grid would read each one twice, and its null-safe join is not hashable.
    // Trino types a bare NULL from the other branches; `arbitrary` skips NULLs for any type.
    templates.tesseract.full_key_aggregate_union_null = 'NULL';
    templates.functions.GROUP_ANY = 'arbitrary({{ expr }})';
    return templates;
  }

  protected override unionFullKeyAggregateEnabled(): boolean {
    return getEnv('tesseractTrinoUnionFullKeyAggregate');
  }
}
