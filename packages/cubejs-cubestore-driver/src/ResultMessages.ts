import { HttpCommand, HttpMessage, HttpQueryResult, HttpQueryResultArrow, HttpQueryResultData } from '../codegen';

type SendControl = (credit: number, cancel: boolean) => void;

/**
 * Whether Cube Store sends nothing else for the same query.
 */
export function isLastMessage(message: HttpMessage): boolean {
  if (message.commandType() !== HttpCommand.HttpQueryResult) {
    return true;
  }

  const result: HttpQueryResult | null = message.command(new HttpQueryResult());

  if (result?.dataType() !== HttpQueryResultData.HttpQueryResultArrow) {
    return true;
  }

  const arrow: HttpQueryResultArrow | null = result.data(new HttpQueryResultArrow());
  return !arrow || arrow.isLast();
}

/**
 * Messages of one result, between the socket and the reader. Each message the reader takes lets
 * Cube Store send one more.
 */
export class ResultMessages {
  protected queue: { message: Buffer, sendControl?: SendControl }[] = [];

  protected isEnded = false;

  protected error: Error | null = null;

  protected sendControl: SendControl | null = null;

  protected wakeReader: (() => void) | null = null;

  protected lastProgressAt = Date.now();

  /** The reader has a part of the result, so it can't start over. */
  public isRead = false;

  public isCancelled = false;

  /** Since when Cube Store has to send something, or `null` while it's the reader's turn. */
  public waitsSince(): number | null {
    return this.queue.length ? null : this.lastProgressAt;
  }

  /** A message that others follow. */
  public push(message: Buffer, sendControl: SendControl) {
    this.lastProgressAt = Date.now();

    if (this.isCancelled) {
      // Cancelled before Cube Store showed that it can stream. It still has to end the result.
      if (!this.sendControl) {
        sendControl(0, true);
      }
      this.sendControl = sendControl;
      return;
    }

    this.sendControl = sendControl;
    this.queue.push({ message, sendControl });
    this.wake();
  }

  public end(message: Buffer) {
    this.isEnded = true;

    if (!this.isCancelled) {
      this.queue.push({ message });
      this.wake();
    }
  }

  public fail(error: Error) {
    this.error = error;
    this.queue = [];
    this.wake();
  }

  /** Forgets what came over a connection that is gone. */
  public restart() {
    this.queue = [];
    this.sendControl = null;
  }

  public cancel() {
    if (this.isCancelled || this.isEnded || this.error) {
      return;
    }

    this.isCancelled = true;
    this.queue = [];
    this.sendControl?.(0, true);
    this.wake();
  }

  /** The next message, or `null` after the last one. */
  public async next(): Promise<Buffer | null> {
    while (true) {
      const next = this.queue.shift();

      if (next) {
        this.isRead = true;
        this.lastProgressAt = Date.now();
        next.sendControl?.(1, false);
        return next.message;
      }

      if (this.isCancelled) {
        return null;
      }

      if (this.error) {
        throw this.error;
      }

      if (this.isEnded) {
        return null;
      }

      await new Promise<void>(resolve => {
        this.wakeReader = resolve;
      });
    }
  }

  protected wake() {
    this.wakeReader?.();
    this.wakeReader = null;
  }
}
