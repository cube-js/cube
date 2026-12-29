import * as stream from 'stream';
import { getEnv } from '@cubejs-backend/shared';

/**
 * The idle timeout destroys the stream with an error, maybe before a reader has subscribed. QueryCache's
 * streamHandler listens for 'error' from the start, so it doesn't become an uncaught exception.
 */
export class QueryStream extends stream.Transform {
  private timeout = getEnv('dbQueryStreamIdleTimeout') * 1000;

  private timer: NodeJS.Timeout | null = null;

  private lastActivity = Date.now();

  public queryKey: string;

  public streams: Map<string, stream.Stream>;

  public aliasNameToMember: { [alias: string]: string } | null;

  public counter = 0;

  /**
   * @constructor
   */
  public constructor({
    key,
    streams,
    aliasNameToMember,
  }: {
    key: string;
    streams: Map<string, stream.Stream>;
    aliasNameToMember: { [alias: string]: string } | null;
  }) {
    super({
      objectMode: true,
      highWaterMark: getEnv('dbQueryStreamHighWaterMark'),
    });
    this.queryKey = key;
    this.streams = streams;
    this.aliasNameToMember = aliasNameToMember;
    this.debounce();
  }

  /**
   * @override
   */
  public _transform(chunk: Record<string, unknown>, encoding: BufferEncoding, callback: stream.TransformCallback) {
    if (this.streams.has(this.queryKey)) {
      this.streams.delete(this.queryKey);
    }
    let row: Record<string, unknown> = {};
    if (this.aliasNameToMember) {
      Object.keys(chunk).forEach((alias) => {
        row[this.aliasNameToMember[alias]] = chunk[alias];
      });
    } else {
      row = chunk;
    }
    if (this.counter < this.readableHighWaterMark) {
      this.counter++;
    } else {
      this.counter = 0;
    }
    this.lastActivity = Date.now();
    callback(null, row);
  }

  /**
   * @override
   */
  public _destroy(error: Error | null, callback: (error?: Error | null) => void) {
    clearTimeout(this.timer);
    if (this.streams.has(this.queryKey)) {
      this.streams.delete(this.queryKey);
    }
    callback(error);
  }

  public debounce() {
    if (this.timer) {
      clearTimeout(this.timer);
    }
    const left = this.timeout - (Date.now() - this.lastActivity);
    this.timer = setTimeout(() => {
      // Rows only move lastActivity: re-arming the timer on every row would be too expensive
      if (Date.now() - this.lastActivity < this.timeout) {
        this.debounce();
        return;
      }
      const seconds = Math.round(this.timeout / 1000);
      this.destroy(new Error(
        `Query stream received no rows for ${seconds} seconds and was closed (CUBEJS_DB_QUERY_STREAM_IDLE_TIMEOUT)`
      ));
    }, Math.max(left, 0));
  }
}
