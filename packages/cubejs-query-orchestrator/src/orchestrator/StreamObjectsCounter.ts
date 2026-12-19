import stream, { pipeline, TransformCallback } from 'stream';
import { displayCLIWarning } from '@cubejs-backend/shared';

export const LARGE_STREAM_THRESHOLD = 100_000;

export class LargeStreamWarning extends stream.Transform {
  public constructor(preAggregationName: string, onWarning: (msg: string) => void, source?: NodeJS.ReadableStream) {
    let count = 0;

    super({
      objectMode: true,
      transform(row: unknown, encoding: BufferEncoding, callback: TransformCallback) {
        count++;

        if (count === LARGE_STREAM_THRESHOLD) {
          const msg = `The pre-aggregation "${preAggregationName}" has more than ${LARGE_STREAM_THRESHOLD} rows. Please consider using an export bucket.`;
          displayCLIWarning(msg);
          onWarning(msg);
        }

        this.push(row);
        callback();
      },
      // pipeline() destroys the source only on this stream's 'close', a tick later.
      // Callers release the source's query or connection right after destroying this stream.
      destroy(error: Error | null, callback: (error: Error | null) => void) {
        const readable = source as stream.Readable | undefined;
        if (readable && typeof readable.destroy === 'function' && !readable.destroyed && !readable.readableEnded) {
          readable.destroy(error ?? undefined);
        }

        callback(error);
      },
    });
  }
}

export function withLargeStreamWarning(
  rowStream: NodeJS.ReadableStream,
  preAggregationName: string,
  onWarning: (msg: string) => void
): LargeStreamWarning {
  const warning = new LargeStreamWarning(preAggregationName, onWarning, rowStream);

  // Not pipe(): it doesn't forward source errors, so a mid-stream driver
  // error was left unhandled and crashed the process.
  pipeline(rowStream, warning, () => {
    // The error reaches the consumer through the returned stream
  });

  return warning;
}
