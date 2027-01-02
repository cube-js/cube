import { getEnv } from '@cubejs-backend/shared';
import { PrestodbQuery } from './PrestodbQuery';

export class TrinoQuery extends PrestodbQuery {
  // `from_iso8601_timestamp` cuts a value to milliseconds, so a partition that ends at
  // `23:59:59.999999` would miss the rows in its last millisecond
  public override timeStampParam() {
    return 'from_iso8601_timestamp_nanos(?)';
  }

  public override timeStampCast(value: string) {
    return `from_iso8601_timestamp_nanos(${value})`;
  }

  public override partitionBoundPrecision(): number {
    return 6;
  }

  // Tables built before date range bounds kept microseconds keep their names
  public override preAggregationStructureVersionSql(sql: string): string {
    return sql.replace(/from_iso8601_timestamp_nanos\(/g, 'from_iso8601_timestamp(');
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
