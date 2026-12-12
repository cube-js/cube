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

  public clone() {
    // no need to actually clone it
    return this;
  }

  public async text() {
    return typeof this.result === 'string' ? this.result : JSON.stringify(this.result);
  }
}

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

type UnsubscribeMessage = {
  unsubscribe: number,
};

type QueuedMessage = Message | UnsubscribeMessage;

type Subscription = {
  message: Message,
  callback: (result: WebSocketTransportResult) => void,
};

class WebSocketTransport implements ITransport<WebSocketTransportResult> {
  protected readonly apiUrl: string;

  protected readonly heartBeatInterval: number = 60;

  protected token: string | undefined;

  protected ws: any = null;

  protected messageCounter: number = 1;

  protected messageIdToSubscription: Record<number, Subscription> = {};

  protected messageQueue: QueuedMessage[] = [];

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

    if (this.ws) {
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

    const ws: any = new WebSocket(this.apiUrl);

    ws.messageIdSent = {};

    ws.sendMessage = (message: any) => {
      if (!message.messageId || message.messageId && !ws.messageIdSent[message.messageId]) {
        ws.send(JSON.stringify(message));
        ws.messageIdSent[message.messageId] = true;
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
          ws.reconcile();
          ws.reconcileTimer = setInterval(() => {
            ws.messageIdSent = {};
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

            return;
          }

          if (Object.keys(this.messageIdToSubscription).length) {
            this.initSocket();
          }
        }
      };

      ws.onerror = ws.onclose;
    });

    this.ws = ws;

    return this.ws.initPromise;
  }

  protected sendMessage(message: QueuedMessage) {
    if ('unsubscribe' in message) {
      const queueLength = this.messageQueue.length;
      this.messageQueue = this.messageQueue.filter(m => !('messageId' in m && m.messageId === message.unsubscribe));
      const requestQueued = this.messageQueue.length < queueLength;

      // Dropping a queued request cancels it only if it was never sent. A subscription re-queues
      // its request after each result, and the heartbeat sends requests past the queue
      if (requestQueued && !this.ws?.messageIdSent[message.unsubscribe]) {
        return;
      }
    }

    this.messageQueue.push(message);

    setTimeout(async () => {
      // Only a queued request may open a connection. An unsubscribe can't: the server dropped
      // the closed connection's subscriptions, for example after close()
      if (!this.ws) {
        this.messageQueue = this.messageQueue.filter(m => !('unsubscribe' in m));
      }

      if (!this.messageQueue.length) {
        return;
      }

      await this.initSocket();
      this.ws.sendQueue();
    }, 100);
  }

  public request(
    method: string,
    { baseRequestId, ...params }: Record<string, unknown>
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

    this.messageIdToSubscription[message.messageId] = {
      message,
      callback: (result) => {
        pendingResults.push(result);
        runNextMessage();
      }
    };

    const transport = this;

    return {
      async subscribe(callback) {
        transport.sendMessage(message);

        const result = await new Promise<WebSocketTransportResult>((resolve) => {
          nextMessage = resolve;
          if (pendingResults.length) {
            runNextMessage();
          }
        });

        return callback(result, () => this.subscribe(callback));
      },
      async unsubscribe() {
        // TODO: Switch to `{ method: 'unsubscribe', messageId }` once servers without this method are out of support,
        // they reply to it with a 500
        transport.sendMessage({ unsubscribe: message.messageId });
        delete transport.messageIdToSubscription[message.messageId];
      }
    };
  }
}

export default WebSocketTransport;
