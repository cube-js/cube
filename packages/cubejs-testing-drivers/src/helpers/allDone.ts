/**
 * Fails like Promise.all, but only when nothing is running anymore: a table whose creation ends after
 * the cleanup would stay in the warehouse.
 */
export async function allDone(promises: Promise<unknown>[]): Promise<void> {
  const failed = (await Promise.allSettled(promises)).find((result) => result.status === 'rejected');
  if (failed) {
    throw failed.reason;
  }
}
