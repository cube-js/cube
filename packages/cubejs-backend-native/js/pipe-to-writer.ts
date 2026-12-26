import type { Readable, Writable } from 'stream';

/**
 * pipe() forwards no errors, and a stream which failed before it is piped emits nothing any
 * more. Both have to reach the writer, or the client waits for a response forever.
 */
export function pipeToWriter(stream: Readable, writable: Writable): void {
  stream.pipe(writable);
  stream.on('error', (err: Error) => {
    writable.destroy(err);
  });

  if (stream.destroyed) {
    writable.destroy(stream.errored || new Error('Query stream was closed before it was read'));
  }
}
