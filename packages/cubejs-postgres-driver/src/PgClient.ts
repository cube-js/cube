import { Client, Connection, QueryResult, ClientConfig, QueryResultRow } from 'pg';

const CANCEL_REQUEST_TIMEOUT = 5000;

export class PgClient extends Client {
  public isEnding(): boolean {
    return (this as any)._ending;
  }

  public isEnded(): boolean {
    return (this as any)._ended;
  }

  public isQueryable(): boolean {
    return (this as any)._queryable;
  }

  /**
   * Asks the server to stop the statement this client is running, with a protocol CancelRequest. It goes
   * over a socket of its own, encrypted like the client's, and proxies such as PgBouncer route it by the
   * same key. Resolves once the server closes that socket, which it does after taking the request.
   */
  public sendCancelRequest(stream?: ClientConfig['stream']): Promise<void> {
    const { host, port, ssl, processID, secretKey } = this as any;

    // Not every server which speaks the protocol hands out a key
    if (!processID) {
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      const connection = new (Connection as any)({ ssl, stream });
      const timer = setTimeout(
        () => connection.stream.destroy(new Error('Timed out sending a cancel request')),
        CANCEL_REQUEST_TIMEOUT
      );
      const send = () => connection.cancel(processID, secretKey);

      connection.once('connect', () => (ssl ? connection.requestSsl() : send()));
      connection.once('sslconnect', send);
      connection.on('error', (e: Error) => {
        clearTimeout(timer);
        connection.stream.destroy();
        reject(e);
      });
      connection.once('end', () => {
        clearTimeout(timer);
        resolve();
      });

      if (host.startsWith('/')) {
        connection.connect(`${host}/.s.PGSQL.${port}`);
      } else {
        connection.connect(port, host);
      }
    });
  }
}

export type PgClientConfig = ClientConfig;
export type PgQueryResult<T extends QueryResultRow = any> = QueryResult<T>;
