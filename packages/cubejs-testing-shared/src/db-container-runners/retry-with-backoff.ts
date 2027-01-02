import { pausePromise } from '@cubejs-backend/shared';

export interface RetryWithBackoffOptions {
  /** Names the operation in the log. */
  label: string;
  attempts: number;
  /** Pause after the first failure, in ms. It doubles after each next one. */
  delay: number;
  isPermanent?: (error: unknown) => boolean;
}

export async function retryWithBackoff<T>(fn: () => Promise<T>, options: RetryWithBackoffOptions): Promise<T> {
  const { label, attempts, delay, isPermanent } = options;

  for (let attempt = 1; ; attempt++) {
    try {
      return await fn();
    } catch (error) {
      if (attempt >= attempts || isPermanent?.(error)) {
        throw error;
      }

      const backoff = delay * (2 ** (attempt - 1));
      console.warn(
        `[testing-shared] ${label} attempt ${attempt}/${attempts} failed, retrying in ${backoff}ms:`,
        error instanceof Error ? error.message : error,
      );

      await pausePromise(backoff);
    }
  }
}
