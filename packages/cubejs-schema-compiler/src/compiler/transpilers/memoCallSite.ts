/**
 * The call site MemoKeyTranspiler gave a `memo(fn)` call as its key, if `key` is one
 */
export const memoCallSiteOf = (key: unknown): string | undefined => {
  if (typeof key !== 'object' || key === null) {
    return undefined;
  }
  const keys = Object.keys(key);
  const { $memoCallSite } = key as { $memoCallSite?: unknown };
  return keys.length === 1 && typeof $memoCallSite === 'string' ? $memoCallSite : undefined;
};
