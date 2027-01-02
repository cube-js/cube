export async function* responseChunks(res: Response): AsyncIterable<Uint8Array> {
  if (!res.body) {
    throw new Error('Unsupported response body type for streaming');
  }

  const reader = res.body.getReader();
  let finished = false;

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        finished = true;
        break;
      }
      if (value) {
        yield value;
      }
    }
  } finally {
    if (!finished) {
      // The reader stopped early: cancel the body so the connection closes. On a body that
      // already errored, cancel() rejects, and that must not replace the original error.
      await reader.cancel().catch(() => undefined);
    }
    reader.releaseLock();
  }
}
