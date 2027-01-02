import { DateRegex, TimeDimensionPredefinedGranularity } from './time.js';

const MONTHS_IN_BUCKET: Record<string, number> = { month: 1, quarter: 3, year: 12 };

const DAY_MS = 24 * 60 * 60 * 1000;
const BUCKET_MS: Record<string, number> = {
  second: 1000,
  minute: 60 * 1000,
  hour: 60 * 60 * 1000,
  day: DAY_MS,
  week: 7 * DAY_MS,
};

// 1970-01-01 is a Thursday, and weeks start on Monday
const bucketOffset = (granularity: string) => (granularity === 'week' ? 3 * DAY_MS : 0);

/**
 * Number of the bucket of a predefined granularity that a date without a time zone is in.
 * It counts in UTC, so a daylight saving change in the local time zone doesn't shift it.
 */
export const bucketNumber = (date: string, granularity: TimeDimensionPredefinedGranularity): number => {
  const utc = new Date(DateRegex.test(date) || date.endsWith('Z') ? date : `${date}Z`);
  const months = MONTHS_IN_BUCKET[granularity];

  return months
    ? Math.floor((utc.getUTCFullYear() * 12 + utc.getUTCMonth()) / months)
    : Math.floor((utc.getTime() + bucketOffset(granularity)) / BUCKET_MS[granularity]);
};

export const bucketStart = (bucket: number, granularity: TimeDimensionPredefinedGranularity): string => {
  const months = MONTHS_IN_BUCKET[granularity];
  const utc = months
    ? Date.UTC(1970, bucket * months - 1970 * 12)
    : bucket * BUCKET_MS[granularity] - bucketOffset(granularity);

  return new Date(utc).toISOString().slice(0, -1);
};
