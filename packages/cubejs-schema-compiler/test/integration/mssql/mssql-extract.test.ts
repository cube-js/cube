import { NativeInstance } from '@cubejs-backend/native';

import { MssqlQuery } from '../../../src/adapter/MssqlQuery';
import { dbRunner } from './MSSqlDbRunner';

// Expected values are what PostgreSQL returns for EXTRACT on the same timestamps
describe('MSSQL SQL API EXTRACT', () => {
  jest.setTimeout(200000);

  const engine = new NativeInstance().newJinjaEngine({ debugInfo: false, filters: {}, workers: 1 });
  const { expressions } = MssqlQuery.prototype.sqlTemplates();
  // The engine renders model files: variables arrive in COMPILE_CONTEXT and are JSON escaped unless safe
  const load = (name: string, variables: string[]) => engine.loadTemplate(
    name,
    variables.map(v => `{% set ${v} = COMPILE_CONTEXT.${v}|safe %}`).join('') + expressions[name]
  );
  load('extract', ['date_part', 'expr']);
  load('extract_epoch_diff', ['left', 'right']);

  const dateParts = ['year', 'quarter', 'month', 'week', 'day', 'doy', 'dow', 'hour', 'minute', 'second', 'epoch'];
  const cases: [string, number[]][] = [
    // Sunday that still belongs to the last ISO week of the previous year
    ['2021-01-03T23:59:59.500000', [2021, 1, 1, 53, 3, 3, 0, 23, 59, 59.5, 1609718399.5]],
    // Monday that already belongs to the first ISO week of the next year
    ['2024-12-30T00:00:00.000000', [2024, 4, 12, 1, 30, 365, 1, 0, 0, 0, 1735516800]],
    ['2024-03-31T12:34:56.789123', [2024, 1, 3, 13, 31, 91, 0, 12, 34, 56.789123, 1711888496.789123]],
    // Before the Unix epoch
    ['1969-12-31T23:59:59.500000', [1969, 4, 12, 1, 31, 365, 3, 23, 59, 59.5, -0.5]],
  ];

  // SQL Server's default is 7 (Sunday first), 1 is common in Europe
  describe.each([1, 7])('with DATEFIRST %i', dateFirst => {
    it.each(cases)('matches PostgreSQL for %s', async (timestamp, expected) => {
      const columns = await Promise.all(dateParts.map(async datePart => {
        const sql = await engine.renderTemplate('extract', { date_part: datePart, expr: 'd' }, null);
        return `${sql} AS [${datePart}]`;
      }));
      const [row] = await dbRunner.testQuery([
        `SET DATEFIRST ${dateFirst}; SELECT ${columns.join(', ')} FROM (SELECT CAST('${timestamp}' AS DATETIME2) AS d) AS t`,
        [],
      ]);

      expect(dateParts.map(datePart => Number(row[datePart]))).toEqual(expected);
    });
  });

  // DATE and TIME have no time part or no date part, which DATEPART refuses to read
  it.each([
    ['DATE', '2024-12-30', ['hour', 'minute', 'second', 'dow'], [0, 0, 0, 1]],
    ['TIME', '12:34:56.5', ['hour', 'minute', 'second'], [12, 34, 56.5]],
    // the parts of the local time, as DATEPART reads them without the cast
    ['DATETIMEOFFSET', '2024-12-30T01:02:03+05:00', ['day', 'hour', 'minute', 'second'], [30, 1, 2, 3]],
  ])('extracts from a %s operand', async (type, value, parts, expected) => {
    const columns = await Promise.all(parts.map(async datePart => {
      const sql = await engine.renderTemplate('extract', { date_part: datePart, expr: 'd' }, null);
      return `${sql} AS [${datePart}]`;
    }));
    const [row] = await dbRunner.testQuery([
      `SELECT ${columns.join(', ')} FROM (SELECT CAST('${value}' AS ${type}) AS d) AS t`,
      [],
    ]);

    expect(parts.map(datePart => Number(row[datePart]))).toEqual(expected);
  });

  it('keeps the fraction when dividing an extracted integer', async () => {
    const month = await engine.renderTemplate('extract', { date_part: 'month', expr: 'd' }, null);
    const [row] = await dbRunner.testQuery([
      `SELECT ${month} / 5 AS n FROM (SELECT CAST('2024-12-30' AS DATETIME2) AS d) AS t`,
      [],
    ]);

    expect(Number(row.n)).toBeCloseTo(2.4, 6);
  });

  it('computes the epoch of a timestamp difference', async () => {
    const sql = await engine.renderTemplate('extract_epoch_diff', {
      left: 'CAST(\'2024-01-02T00:00:00.500\' AS DATETIME2)',
      right: 'CAST(\'2024-01-01T00:00:00\' AS DATETIME2)',
    }, null);
    const [row] = await dbRunner.testQuery([`SELECT ${sql} AS n`, []]);

    expect(Number(row.n)).toBe(86400.5);
  });
});
