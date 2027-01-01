/* globals describe,test,expect,jest */

import { dateParser } from '../src/date-parser';
import { UserError } from '../src/user-error';

describe('dateParser', () => {
  test('custom daily ranges returns day aligned dateRange', () => {
    expect(dateParser('from 1 days ago to now', 'UTC')).toStrictEqual(
      [dateParser('yesterday', 'UTC')[0], dateParser('today', 'UTC')[1]]
    );
  });

  test('last 1 day', () => {
    expect(dateParser('last 1 day', 'UTC')).toStrictEqual(
      [dateParser('yesterday', 'UTC')[0], dateParser('yesterday', 'UTC')[1]]
    );
  });

  test('next 1 day', () => {
    expect(dateParser('next 1 day', 'UTC')).toStrictEqual(
      [dateParser('tomorrow', 'UTC')[0], dateParser('tomorrow', 'UTC')[1]]
    );
  });

  test('today', () => {
    const start = new Date();
    const end = new Date();
    start.setUTCHours(0, 0, 0, 0);
    end.setUTCHours(23, 59, 59, 999);
    expect(dateParser('today', 'UTC')).toStrictEqual(
      [start.toISOString().replace('Z', ''), end.toISOString().replace('Z', '')]
    );
  });

  test('last 6 hours', () => {
    expect(dateParser('last 6 hours', 'UTC')).toStrictEqual(
      [
        new Date((Math.floor(new Date().getTime() / (1000 * 60 * 60)) - 6) * (1000 * 60 * 60)).toISOString().replace('Z', ''),
        new Date((Math.floor(new Date().getTime() / (1000 * 60 * 60))) * (1000 * 60 * 60) - 1).toISOString().replace('Z', '')
      ]
    );
  });

  test('from 23 hours ago to now', () => {
    expect(dateParser('from 23 hours ago to now', 'UTC')).toStrictEqual(
      [
        new Date((Math.floor(new Date().getTime() / (1000 * 60 * 60)) - 23) * (1000 * 60 * 60)).toISOString().replace('Z', ''),
        new Date((Math.ceil(new Date().getTime() / (1000 * 60 * 60))) * (1000 * 60 * 60) - 1).toISOString().replace('Z', '')
      ]
    );
  });

  test('from now to 23 hours from now', () => {
    expect(dateParser('from now to 23 hours from now', 'UTC')).toStrictEqual(
      [
        new Date((Math.floor(new Date().getTime() / (1000 * 60 * 60))) * (1000 * 60 * 60)).toISOString().replace('Z', ''),
        new Date((Math.ceil(new Date().getTime() / (1000 * 60 * 60)) + 23) * (1000 * 60 * 60) - 1).toISOString().replace('Z', '')
      ]
    );
  });

  test('from 1 hour ago to now LA', () => {
    // 'Z' stands for Zulu time, which is also GMT and UTC.
    const now = '2020-09-22T13:03:20.518Z';
    // LA is GMT-0700, 7 hours diff
    const tz = 'America/Los_Angeles';

    expect(dateParser('from 1 hour ago to now', tz, now)).toStrictEqual(
      [
        '2020-09-22T05:00:00.000',
        '2020-09-22T06:59:59.999'
      ]
    );
  });

  test.each([
    ['from january 1 2025 to october 5 2025', '2025-01-01T00:00:00.000', '2025-10-05T23:59:59.999'],
    ['from October 1 2025 to October 5 2025', '2025-10-01T00:00:00.000', '2025-10-05T23:59:59.999'],
  ])('%s', (dateString, start, end) => {
    expect(dateParser(dateString, 'UTC')).toStrictEqual([start, end]);
  });

  describe('named periods inside a from … to … range', () => {
    beforeEach(() => {
      jest.spyOn(Date, 'now').mockReturnValue(Date.UTC(2021, 4, 5, 3, 30, 0, 0));
    });

    afterEach(() => {
      jest.restoreAllMocks();
    });

    test.each([
      ['from yesterday to now', '2021-05-04T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['From Yesterday To Today', '2021-05-04T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['from 7 days ago to yesterday', '2021-04-28T00:00:00.000', '2021-05-04T23:59:59.999'],
      ['from today to tomorrow', '2021-05-05T00:00:00.000', '2021-05-06T23:59:59.999'],
      ['from 2021-01-15 to today', '2021-01-15T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['from last month to now', '2021-04-01T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['from last week to this week', '2021-04-26T00:00:00.000', '2021-05-09T23:59:59.999'],
      ['from last 3 months to next 2 days', '2021-02-01T00:00:00.000', '2021-05-07T23:59:59.999'],
      ['from 2021-01-15 to this hour', '2021-01-15T00:00:00.000', '2021-05-05T03:59:59.999'],
      ['from last 2 hours to 2021-05-10', '2021-05-05T01:00:00.000', '2021-05-10T23:59:59.999'],
      ['from now to next 3 hours', '2021-05-05T03:00:00.000', '2021-05-05T06:59:59.999'],
      ['from last 2 hours to now', '2021-05-05T01:00:00.000', '2021-05-05T03:59:59.999'],
      ['from 3 days before yesterday to now', '2021-05-01T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['from 2021-01-15 to 2 days after tomorrow', '2021-01-15T00:00:00.000', '2021-05-08T23:59:59.999'],
      ['from start of this week to end of this week', '2021-05-03T00:00:00.000', '2021-05-09T23:59:59.999'],
      ['from the beginning of last month to now', '2021-04-01T00:00:00.000', '2021-05-05T23:59:59.999'],
      ['from 2021-01-15 to the end of this year', '2021-01-15T00:00:00.000', '2021-12-31T23:59:59.999'],
      ['from monday to friday last week', '2021-04-26T00:00:00.000', '2021-05-02T23:59:59.999'],
      ['from yesterday to 2 hours ago', '2021-05-04T00:00:00.000', '2021-05-05T01:59:59.999'],
    ])('%s', (dateString, start, end) => {
      expect(dateParser(dateString, 'UTC', new Date(Date.now()))).toStrictEqual([start, end]);
    });

    test('ignores a line break at the end', () => {
      expect(dateParser('from yesterday to now\n', 'UTC')).toStrictEqual(dateParser('from yesterday to now', 'UTC'));
    });

    test('uses the time zone of the query', () => {
      expect(dateParser('from yesterday to now', 'America/Los_Angeles', new Date(Date.now()))).toStrictEqual(
        ['2021-05-03T00:00:00.000', '2021-05-04T23:59:59.999']
      );
    });

    test('throws an error when the other side is invalid', () => {
      expect(() => dateParser('from invalid to yesterday', 'UTC')).toThrow('Can\'t parse date: \'invalid\'');
      expect(() => dateParser('from yesterday to invalid', 'UTC')).toThrow('Can\'t parse date: \'invalid\'');
    });
  });

  test('from 1 quarter ago to now', () => {
    const now = new Date(2021, 4, 3, 12, 0, 0, 0);
    Date.now = jest.fn().mockReturnValue(now);

    expect(dateParser('from 1 quarter ago to now', 'UTC', now)).toStrictEqual(
      ['2021-02-03T00:00:00.000', '2021-05-03T23:59:59.999']
    );

    Date.now.mockRestore();
  });

  test('from 7 days ago to now', () => {
    expect(dateParser('from 7 days ago to now', 'UTC')).toStrictEqual(
      [dateParser('last 7 days', 'UTC')[0], dateParser('today', 'UTC')[1]]
    );
  });

  test('from 7 days ago to 7 days from now', () => {
    expect(dateParser('from 7 days ago to 7 days from now', 'UTC')).toStrictEqual([
      dateParser('last 7 days', 'UTC')[0], dateParser('next 7 days', 'UTC')[1]
    ]);
  });

  test('unexpected date', () => {
    expect(() => dateParser('unexpected date', 'UTC')).toThrowError(
      'Can\'t parse date: \'unexpected date\'',
    );
  });

  test('last 2 quarters', () => {
    const now = new Date(2021, 1, 15, 13, 0, 0, 0);
    Date.now = jest.fn().mockReturnValue(now);

    expect(dateParser('last 2 quarters', 'UTC', now)).toStrictEqual([
      '2020-07-01T00:00:00.000',
      '2020-12-31T23:59:59.999',
    ]);

    Date.now.mockRestore();
  });

  test('last 6 months from month with less days than previous month', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 1, 15, 13, 0, 0, 0));

    expect(dateParser('last 6 months', 'UTC', new Date(2021, 1, 15, 13, 0, 0, 0))).toStrictEqual([
      '2020-08-01T00:00:00.000',
      '2021-01-31T23:59:59.999',
    ]);

    Date.now.mockRestore();
  });

  test('last 6 months from month with more days than previous month', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 2, 15, 13, 0, 0, 0));

    expect(dateParser('last 6 months', 'UTC', new Date(2021, 1, 15, 13, 0, 0, 0))).toStrictEqual([
      '2020-09-01T00:00:00.000',
      '2021-02-28T23:59:59.999',
    ]);

    Date.now.mockRestore();
  });

  test('next 6 months', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 1, 20, 13, 0, 0, 0));
    expect(dateParser('next 6 months', 'UTC', new Date(2021, 1, 20, 13, 0, 0, 0))).toStrictEqual([
      '2021-03-01T00:00:00.000',
      '2021-08-31T23:59:59.999',
    ]);

    Date.now.mockRestore();
  });

  test('next month', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 2, 5, 13, 0, 0, 0));
    expect(dateParser('next month', 'UTC', new Date(2021, 2, 5, 13, 0, 0, 0))).toStrictEqual(
      [
        '2021-04-01T00:00:00.000',
        '2021-04-30T23:59:59.999'
      ]
    );

    Date.now.mockRestore();
  });

  test('next 5 days', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 2, 5, 13, 0, 0, 0));
    expect(dateParser('next 5 days', 'UTC', new Date(2021, 2, 5, 13, 0, 0, 0))).toStrictEqual(
      [
        '2021-03-06T00:00:00.000',
        '2021-03-10T23:59:59.999'
      ]
    );

    Date.now.mockRestore();
  });

  test('throws error on from invalid date to date', () => {
    expect(() => dateParser('from invalid to 2020-02-02', 'UTC')).toThrow(
      'Can\'t parse date: \'invalid\''
    );
  });

  test('throws error on from date to invalid date', () => {
    expect(() => dateParser('from 2020-02-02 to invalid', 'UTC')).toThrow(
      'Can\'t parse date: \'invalid\''
    );
  });

  test('throws UserError on from/to range with a side longer than 50 chars', () => {
    const dateString = `from ${'2020-01-01 '.repeat(6)}to 2020-02-02`;
    expect(() => dateParser(dateString, 'UTC')).toThrow(UserError);
    expect(() => dateParser(dateString, 'UTC')).toThrow(
      `Can't parse date range: '${dateString}'`
    );
  });

  test('from 12AM till now by hour', () => {
    Date.now = jest.fn().mockReturnValue(new Date(2021, 2, 5, 13, 0, 0, 0));
    expect(dateParser('2 weeks ago by hour', 'UTC', new Date(Date.UTC(2021, 2, 5, 13, 0, 0, 0)))).toStrictEqual(
      [
        '2021-02-19T13:00:00.000',
        '2021-02-19T13:59:59.999'
      ]
    );

    Date.now.mockRestore();
  });
});
