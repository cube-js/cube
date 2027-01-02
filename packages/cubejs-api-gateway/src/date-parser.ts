import moment from 'moment-timezone';
import { parse, ParsedComponents } from 'chrono-node';

import { UserError } from './user-error';

const momentFromResult = (result: ParsedComponents, timezone: string): moment.Moment => {
  const dateMoment = moment().tz(timezone);

  dateMoment.set('year', result.get('year') as number);
  dateMoment.set('month', (result.get('month') as number) - 1);
  dateMoment.set('date', result.get('day') as number);
  dateMoment.set('hour', result.get('hour') as number);
  dateMoment.set('minute', result.get('minute') as number);
  dateMoment.set('second', result.get('second') as number);
  dateMoment.set('millisecond', result.get('millisecond') as number);

  return dateMoment;
};

const formatRange = (range: moment.Moment[]): string[] => range.map(d => d.format(moment.HTML5_FMT.DATETIME_LOCAL_MS));

const exactGranularity = (text: string): moment.unitOfTime.StartOf => (
  (['second', 'minute', 'hour'] as const).find(g => text.includes(g)) || 'day'
);

const RELATIVE_PERIOD = '(this|last|next)\\s+(\\d+\\s+)?(day|week|month|year|quarter|hour|minute|second)';
const NAMED_PERIOD = `(the\\s+)?(today|yesterday|tomorrow|${RELATIVE_PERIOD}s?)`;

// Whole sides of `from … to …`
const FROM_PERIOD = new RegExp(`^((the\\s+)?(start|beginning)\\s+of\\s+)?${NAMED_PERIOD}$`);
const TO_PERIOD = new RegExp(`^((the\\s+)?end\\s+of\\s+)?${NAMED_PERIOD}$`);

/**
 * Range of a period with a name, such as `today` or `last 3 months`, or null if the text has none.
 */
const parseNamedPeriod = (dateString: string, timezone: string): [moment.Moment, moment.Moment] | null => {
  const relMatch = dateString.match(/(this|last|next)\s+(day|week|month|year|quarter|hour|minute|second)/);
  const relNMatch = relMatch ? null : dateString.match(/(last|next)\s+(\d+)\s+(day|week|month|year|quarter|hour|minute|second)/);

  if (relMatch) {
    const unit = relMatch[2] as moment.unitOfTime.DurationConstructor & moment.unitOfTime.StartOf;
    let start = moment.tz(timezone);
    let end = moment.tz(timezone);
    if (relMatch[1] === 'last') {
      start = start.add(-1, unit);
      end = end.add(-1, unit);
    }
    if (relMatch[1] === 'next') {
      start = start.add(1, unit);
      end = end.add(1, unit);
    }

    const span = unit === 'week' ? 'isoWeek' : unit;
    return [start.startOf(span), end.endOf(span)];
  }

  if (relNMatch) {
    const unit = relNMatch[3] as moment.unitOfTime.DurationConstructor & moment.unitOfTime.StartOf;

    let start = moment.tz(timezone);
    let end = moment.tz(timezone);
    if (relNMatch[1] === 'last') {
      start = start.add(-parseInt(relNMatch[2], 10), unit);
      end = end.add(-1, unit);
    }
    if (relNMatch[1] === 'next') {
      start = start.add(1, unit);
      end = end.add(parseInt(relNMatch[2], 10), unit);
    }

    const span = unit === 'week' ? 'isoWeek' : unit;
    return [start.startOf(span), end.endOf(span)];
  }

  if (dateString.match(/today/)) {
    return [moment.tz(timezone).startOf('day'), moment.tz(timezone).endOf('day')];
  }

  if (dateString.match(/yesterday/)) {
    return [
      moment.tz(timezone).startOf('day').add(-1, 'day'),
      moment.tz(timezone).endOf('day').add(-1, 'day')
    ];
  }

  if (dateString.match(/tomorrow/)) {
    return [
      moment.tz(timezone).startOf('day').add(1, 'day'),
      moment.tz(timezone).endOf('day').add(1, 'day')
    ];
  }

  return null;
};

export function dateParser(dateString: string, timezone: string, now: Date = new Date()): string[] {
  let momentRange: moment.Moment[];
  dateString = dateString.toLowerCase();

  // The sides of `from … to …` can be named periods too, so check for it first
  const isFromTo = dateString.startsWith('from ') && dateString.includes(' to ', 'from '.length);
  const namedPeriod = isFromTo ? null : parseNamedPeriod(dateString, timezone);

  if (isFromTo) {
    const match = dateString.match(/^from (.{0,50}) to (.{0,50})$/s);
    if (!match) {
      throw new UserError(`Can't parse date range: '${dateString}'`);
    }

    let [, from, to] = match;
    from = from.trim();
    to = to.trim();

    const fromPeriod = FROM_PERIOD.test(from) ? parseNamedPeriod(from, timezone) : null;
    const toPeriod = TO_PERIOD.test(to) ? parseNamedPeriod(to, timezone) : null;

    // Chrono misreads a relative period with other words, such as `friday last week`, so the range is that whole period
    const misread = [!fromPeriod && from, !toPeriod && to].some(side => side && new RegExp(RELATIVE_PERIOD).test(side));
    const wholePeriod = misread ? parseNamedPeriod(dateString, timezone) : null;
    if (wholePeriod) {
      return formatRange(wholePeriod);
    }

    const current = moment(now).tz(timezone);
    const reference = new Date(current.format(moment.HTML5_FMT.DATETIME_LOCAL_MS));
    const fromResults = fromPeriod ? [] : parse(from, reference);
    const toResults = toPeriod ? [] : parse(to, reference);

    if (!fromPeriod && !fromResults?.length) {
      throw new UserError(`Can't parse date: '${from}'`);
    }

    if (!toPeriod && !toResults?.length) {
      throw new UserError(`Can't parse date: '${to}'`);
    }

    // A unit in a named period also rounds `now` on the other side, but not a date there
    const fromGranularity = exactGranularity(toPeriod && from !== 'now' ? from : dateString);
    const toGranularity = exactGranularity(fromPeriod && to !== 'now' ? to : dateString);
    momentRange = [
      fromPeriod ? fromPeriod[0] : momentFromResult(fromResults[0].start, timezone).startOf(fromGranularity),
      toPeriod ? toPeriod[1] : momentFromResult(toResults[0].start, timezone).endOf(toGranularity)
    ];
  } else if (namedPeriod) {
    momentRange = namedPeriod;
  } else {
    const current = moment(now).tz(timezone);
    const results = parse(dateString, new Date(current.format(moment.HTML5_FMT.DATETIME_LOCAL_MS)));

    if (!results?.length) {
      throw new UserError(`Can't parse date: '${dateString}'`);
    }

    const granularity = exactGranularity(dateString);
    momentRange = results[0].end ? [
      momentFromResult(results[0].start, timezone),
      momentFromResult(results[0].end, timezone)
    ] : [
      momentFromResult(results[0].start, timezone),
      momentFromResult(results[0].start, timezone)
    ];
    momentRange = [momentRange[0].startOf(granularity), momentRange[1].endOf(granularity)];
  }

  return formatRange(momentRange);
}
