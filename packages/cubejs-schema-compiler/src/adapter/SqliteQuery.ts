import moment from 'moment-timezone';
import { parseSqlInterval, splitSqlInterval } from '@cubejs-backend/shared';

import { BaseQuery } from './BaseQuery';
import { BaseFilter } from './BaseFilter';
import type { QueryFilterTreeItem } from './QueryTypes';
import { BaseTimeDimension } from './BaseTimeDimension';

const GRANULARITY_TO_INTERVAL: Record<string, (date: string) => string> = {
  day: (date) => `strftime('%Y-%m-%dT00:00:00.000', ${date})`,
  week: (date) => `strftime('%Y-%m-%dT00:00:00.000', CASE WHEN date(${date}, 'weekday 1') = date(${date}) THEN date(${date}, 'weekday 1') ELSE date(${date}, 'weekday 1', '-7 days') END)`,
  hour: (date) => `strftime('%Y-%m-%dT%H:00:00.000', ${date})`,
  minute: (date) => `strftime('%Y-%m-%dT%H:%M:00.000', ${date})`,
  second: (date) => `strftime('%Y-%m-%dT%H:%M:%S.000', ${date})`,
  month: (date) => `strftime('%Y-%m-01T00:00:00.000', ${date})`,
  year: (date) => `strftime('%Y-01-01T00:00:00.000', ${date})`,
  quarter: (date) => `CASE
      WHEN cast(strftime('%m', ${date}) as integer) BETWEEN 1 AND 3 THEN strftime('%Y-01-01T00:00:00.000', ${date})
      WHEN cast(strftime('%m', ${date}) as integer) BETWEEN 4 AND 6 THEN strftime('%Y-04-01T00:00:00.000', ${date})
      WHEN cast(strftime('%m', ${date}) as integer) BETWEEN 7 AND 9 THEN strftime('%Y-07-01T00:00:00.000', ${date})
      ELSE strftime('%Y-10-01T00:00:00.000', ${date})
    END`
};

class SqliteFilter extends BaseFilter {
  public likeIgnoreCase(column: string, not: boolean, param: unknown, type: string) {
    const p = (!type || type === 'contains' || type === 'ends') ? '\'%\' || ' : '';
    const s = (!type || type === 'contains' || type === 'starts') ? ' || \'%\'' : '';
    return `${column}${not ? ' NOT' : ''} LIKE ${p}${this.allocateParam(param)}${s} COLLATE NOCASE`;
  }
}

export class SqliteQuery extends BaseQuery {
  public newFilter(filter: QueryFilterTreeItem) {
    return new SqliteFilter(this, filter);
  }

  public convertTz(field: string) {
    return `${this.timeStampCast(field)} || '${
      moment().tz(this.timezone).format('Z')
        .replace('-', '+')
        .replace('+', '-')
    }'`;
  }

  public floorSql(numeric: string) {
    // SQLite doesnt support FLOOR
    return `(CAST((${numeric}) as int) - ((${numeric}) < CAST((${numeric}) as int)))`;
  }

  public timeStampCast(value: string) {
    return `strftime('%Y-%m-%dT%H:%M:%f', ${value})`;
  }

  public dateTimeCast(value: string) {
    return `strftime('%Y-%m-%dT%H:%M:%f', ${value})`;
  }

  public subtractInterval(date: string, interval: string) {
    return this.applyInterval(date, interval, -1);
  }

  public addInterval(date: string, interval: string) {
    return this.applyInterval(date, interval, 1);
  }

  // A strftime modifier carries a single unit, so a compound interval becomes one modifier per
  // unit. SQLite has no week or quarter modifier and yields NULL for one, so those fold into
  // days and months.
  protected applyInterval(date: string, interval: string, sign: 1 | -1): string {
    const { week, quarter, ...parsed } = parseSqlInterval(interval);
    if (week) {
      parsed.day = (parsed.day ?? 0) + week * 7;
    }
    if (quarter) {
      parsed.month = (parsed.month ?? 0) + quarter * 3;
    }

    const signed = Object.entries(parsed).map(([unit, value]) => `${value * sign} ${unit}`).join(' ');
    if (!signed) {
      return this.timeStampCast(date);
    }
    const modifiers = splitSqlInterval(signed).map(part => `'${part}'`).join(', ');

    return `strftime('%Y-%m-%dT%H:%M:%f', ${date}, ${modifiers})`;
  }

  public timeGroupedColumn(granularity: string, dimension: string) {
    return GRANULARITY_TO_INTERVAL[granularity](dimension);
  }

  public seriesSql(timeDimension: BaseTimeDimension) {
    const values = timeDimension.timeSeries().map(
      ([from, to]) => `select '${from}' f, '${to}' t`
    ).join(' UNION ALL ');
    return `SELECT dates.f date_from, dates.t date_to FROM (${values}) AS dates`;
  }

  public nowTimestampSql() {
    // eslint-disable-next-line quotes
    return `strftime('%Y-%m-%dT%H:%M:%fZ', 'now')`;
  }

  public unixTimestampSql() {
    // eslint-disable-next-line quotes
    return `strftime('%s','now')`;
  }

  public sqlTemplates() {
    const templates = super.sqlTemplates();
    delete templates.functions.WIDTH_BUCKET;
    // SQLite has no variance or standard deviation aggregates
    delete templates.functions.STDDEV_SAMP;
    delete templates.functions.STDDEV_POP;
    delete templates.functions.VAR_SAMP;
    delete templates.functions.VAR_POP;
    // SQLite has no covariance aggregates
    delete templates.functions.COVAR_POP;
    delete templates.functions.COVAR_SAMP;
    // A compound select takes no parenthesised operands in SQLite, so the SQL API leaves
    // set operations to post processing here rather than pushing them down.
    delete templates.statements.union;
    return templates;
  }
}
