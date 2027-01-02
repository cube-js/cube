import WebSocket from 'isomorphic-ws';

import type { CloseEvent, MessageEvent } from 'ws';
import type { ITransport, ITransportResponse } from '@cubejs-client/core';

class WebSocketTransportResult {
  protected readonly status: unknown;

  protected readonly result: unknown;

  public constructor({ status, message }: { status: unknown, message: unknown }) {
    this.status = status;
    this.result = message;
  }

  public async json() {
    return this.result;
  }

  public isContinueWait(): boolean {
    const error = (this.result as { error?: unknown } | undefined)?.error;
    return typeof error === 'string' && error.includes('Continue wait');
  }

  public clone() {
    // no need to actually clone it
    return this;
  }

  public async text() {
    return typeof this.result === 'string' ? this.result : JSON.stringify(this.result);
  }
}

// Delay before the second reconnect attempt in a row, doubled for each later one
const RECONNECT_BASE_DELAY_MS = 500;
const RECONNECT_MAX_DELAY_MS = 10000;

type WebSocketTransportOptions = {
  authorization?: string,
  apiUrl: string,
  // @deprecated
  hearBeatInterval?: number,
  heartBeatInterval?: number,
};

type Message = {
  messageId: number,
  requestId: any,
  method: string,
  params: Record<string, unknown>,
};

type Subscription = {
  message: Message,
  callback: (result: WebSocketTransportResult) => void,
  // Sent, and the server hasn't responded yet
  inFlight: boolean,
};

class WebSocketTransport implements ITransport<WebSocketTransportResult> {
  protected readonly apiUrl: string;

  protected readonly heartBeatInterval: number = 60;

  protected token: string | undefined;

  protected ws: any = null;

  protected messageCounter: number = 1;

  protected messageIdToSubscription: Record<number, Subscription> = {};

  protected messageQueue: Message[] = [];

  // Since a connection last stayed up for longer than `RECONNECT_MAX_DELAY_MS`
  protected reconnectAttempts: number = 0;

  protected reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  public constructor({ authorization, apiUrl, heartBeatInterval, hearBeatInterval }: WebSocketTransportOptions) {
    this.token = authorization;
    this.apiUrl = apiUrl;

    if (heartBeatInterval) {
      this.heartBeatInterval = heartBeatInterval;
    } else if (hearBeatInterval) {
      console.warn('Option hearBeatInterval is deprecated. It was replaced by heartBeatInterval.');
      this.heartBeatInterval = hearBeatInterval;
    }
  }

  public set authorization(token) {
    this.token = token;

    // A connecting socket sends the current token once it opens
    if (this.ws && this.ws.readyState !== WebSocket.CONNECTING) {
      // Closing a connection on purpose isn't a failed attempt
      this.reconnectAttempts = 0;
      this.ws.close();
    }
  }

  public async close(): Promise<void> {
    if (this.ws) {
      // Flush send queue before sending close frame; a connecting socket can't send yet
      if (this.ws.readyState === WebSocket.OPEN) {
        this.ws.sendQueue();
      }

      this.ws.close();
    }
  }

  public get authorization() {
    return this.token;
  }

  protected initSocket() {
    if (this.ws) {
      return this.ws.initPromise;
    }

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    const ws: any = new WebSocket(this.apiUrl);

    ws.messageIdSent = {};

    ws.sendMessage = (message: any) => {
      if (!message.messageId || message.messageId && !ws.messageIdSent[message.messageId]) {
        ws.send(JSON.stringify(message));
        ws.messageIdSent[message.messageId] = true;

        const subscription = this.messageIdToSubscription[message.messageId];
        if (subscription) {
          subscription.inFlight = true;
        }
      }
    };

    ws.sendQueue = () => {
      this.messageQueue.forEach(message => ws.sendMessage(message));
      this.messageQueue = [];
    };

    ws.reconcile = () => {
      if (new Date().getTime() - ws.lastMessageTimestamp.getTime() > 4 * this.heartBeatInterval * 1000) {
        ws.close();
      } else {
        Object.keys(this.messageIdToSubscription).forEach(messageId => {
          // @ts-ignore
          ws.sendMessage(this.messageIdToSubscription[messageId].message);
        });
      }
    };

    ws.lastMessageTimestamp = new Date();

    ws.initPromise = new Promise<void>(resolve => {
      ws.onopen = () => {
        ws.sendMessage({ authorization: this.authorization });
      };

      ws.onmessage = (event: MessageEvent) => {
        ws.lastMessageTimestamp = new Date();

        const message: any = JSON.parse(event.data.toString());
        if (message.handshake) {
          ws.connectedAt = Date.now();
          ws.reconcile();
          ws.reconcileTimer = setInterval(() => {
            // Repeating a request the server still works on would bring a second response to it.
            // Subscriptions need the refresh anyway
            const messageIdSent: Record<number, boolean> = {};
            Object.values(this.messageIdToSubscription).forEach(({ inFlight, message: { messageId, method } }) => {
              if (method !== 'subscribe' && inFlight && ws.messageIdSent[messageId]) {
                messageIdSent[messageId] = true;
              }
            });
            ws.messageIdSent = messageIdSent;
            ws.reconcile();
          }, this.heartBeatInterval * 1000);
          resolve();
        }

        if (this.messageIdToSubscription[message.messageId]) {
          this.messageIdToSubscription[message.messageId].callback(
            new WebSocketTransportResult(message)
          );
        }

        ws.sendQueue();
      };

      ws.onclose = (event: CloseEvent) => {
        if (ws && ws.readyState !== WebSocket.CLOSED && ws.readyState !== WebSocket.CLOSING) {
          ws.close();
        }

        if (ws.reconcileTimer) {
          clearInterval(ws.reconcileTimer);
          ws.reconcileTimer = null;
        }

        if (this.ws === ws) {
          this.ws = null;

          // Close code 1009: Message Too Big. Server rejects messages exceeding maxPayload
          // without decoding. Retrying would cause an infinite loop, so we notify subscribers
          // and clear subscriptions instead.
          if (event?.code === 1009) {
            const error = new WebSocketTransportResult({
              status: 413,
              message: { error: event?.reason || 'WebSocket message too big' }
            });

            Object.values(this.messageIdToSubscription).forEach(sub => {
              sub.callback(error);
            });

            this.messageIdToSubscription = {};
            this.messageQueue = [];
            this.resetReconnectIfIdle();

            return;
          }

          // A handshake or a response doesn't prove that the connection works: a pending request
          // can make the server close every connection it's sent over
          if (ws.connectedAt && Date.now() - ws.connectedAt > RECONNECT_MAX_DELAY_MS) {
            this.reconnectAttempts = 0;
          }

          this.reconnect();
        }
      };

      ws.onerror = ws.onclose;
    });

    this.ws = ws;

    return this.ws.initPromise;
  }

  /**
   * With nothing pending, an outage mustn't delay a later request or keep a timer running.
   */
  protected resetReconnectIfIdle(): boolean {
    if (Object.keys(this.messageIdToSubscription).length) {
      return false;
    }

    this.reconnectAttempts = 0;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    return true;
  }

  /**
   * Reconnects if anything is pending: right away after a connection that stayed up, and with
   * a growing delay while connections keep failing.
   */
  protected reconnect() {
    if (this.resetReconnectIfIdle()) {
      return;
    }

    const attempt = this.reconnectAttempts++;
    if (attempt === 0) {
      this.initSocket();
      return;
    }

    const delay = Math.min(RECONNECT_BASE_DELAY_MS * 2 ** (attempt - 1), RECONNECT_MAX_DELAY_MS);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.initSocket();
      // Jitter, so that clients don't all come back at the same moment
    }, delay * (0.5 + Math.random() / 2));
  }

  protected sendMessage(message: any, isNewRequest: boolean = false) {
    // A request dropped in the meantime, for example after a message that was too big, must not
    // be sent again: nothing would receive its result
    if (message.messageId && !this.messageIdToSubscription[message.messageId]) {
      return;
    }

    if (message.unsubscribe && this.messageQueue.find(m => m.messageId === message.unsubscribe)) {
      this.messageQueue = this.messageQueue.filter(m => m.messageId !== message.unsubscribe);
    } else {
      this.messageQueue.push(message);
    }

    setTimeout(async () => {
      if (!this.ws) {
        // The queue can only hold an unsubscribe for a connection that is gone
        if (!Object.keys(this.messageIdToSubscription).length) {
          this.messageQueue = [];
          return;
        }

        // A subscription sends its message again after each result, which mustn't skip the delay
        if (this.reconnectTimer && !isNewRequest) {
          return;
        }
      }

      await this.initSocket();
      this.ws.sendQueue();
    }, 100);
  }

  public request(
    method: string,
    { baseRequestId, signal, ...params }: Record<string, unknown> & { signal?: AbortSignal }
  ): ITransportResponse<WebSocketTransportResult> {
    const message: Message = {
      messageId: this.messageCounter++,
      requestId: baseRequestId,
      method,
      params
    };

    const pendingResults: WebSocketTransportResult[] = [];
    let nextMessage: ((value: any) => void) | null = null;

    const runNextMessage = () => {
      if (nextMessage) {
        nextMessage(pendingResults.pop());
        nextMessage = null;
      }
    };

    const subscription: Subscription = {
      message,
      inFlight: false,
      callback: (result) => {
        subscription.inFlight = false;
        pendingResults.push(result);
        runNextMessage();
      }
    };

    const transport = this;
    let isNewRequest = true;
    let abortedResult: WebSocketTransportResult | null = null;
    let removeAbortListener: (() => void) | null = null;

    const release = () => {
      removeAbortListener?.();

      if (!transport.messageIdToSubscription[message.messageId]) {
        return;
      }

      // TODO: Switch to `{ method: 'unsubscribe', messageId }` once servers without this method are out of support,
      // they reply to it with a 500
      transport.sendMessage({ unsubscribe: message.messageId });
      delete transport.messageIdToSubscription[message.messageId];
      transport.resetReconnectIfIdle();
    };

    // The server never learns about the signal: an abort drops the request and answers it here,
    // with the messages `HttpTransport` uses
    const abort = () => {
      abortedResult = new WebSocketTransportResult({
        status: undefined,
        message: { error: signal?.reason?.name === 'TimeoutError' ? 'timeout' : 'aborted' }
      });
      subscription.callback(abortedResult);
      release();
    };

    if (signal?.aborted) {
      abort();
    } else {
      this.messageIdToSubscription[message.messageId] = subscription;
      signal?.addEventListener('abort', abort);
      removeAbortListener = () => signal?.removeEventListener('abort', abort);
    }

    return {
      async subscribe(callback) {
        transport.sendMessage(message, isNewRequest);
        isNewRequest = false;

        const result = await new Promise<WebSocketTransportResult>((resolve) => {
          nextMessage = resolve;
          if (pendingResults.length) {
            runNextMessage();
          }
        });

        return callback(result, () => {
          // The caller has got the abort, and a subscription would ask for the next result forever
          if (result === abortedResult) {
            return Promise.resolve(null as any);
          }

          // The server runs a subscription again by itself, and any other method once per message,
          // so a retry after `Continue wait` has to send the message again, unless the heartbeat
          // already did. After a result, the next heartbeat does
          if (method !== 'subscribe' && result.isContinueWait() && !subscription.inFlight && transport.ws) {
            delete transport.ws.messageIdSent[message.messageId];
          }

          return this.subscribe(callback);
        });
      },
      async unsubscribe() {
        release();
      }
    };
  }
}

export default WebSocketTransport;
