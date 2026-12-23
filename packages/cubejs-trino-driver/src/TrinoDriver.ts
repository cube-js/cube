import { IncomingMessage, STATUS_CODES } from 'http';
import { PrestoDriver, PrestoDriverConfiguration } from '@cubejs-backend/prestodb-driver';
import { TrinoQuery } from '@cubejs-backend/schema-compiler';

export type TrinoDriverConfiguration = Omit<PrestoDriverConfiguration, 'engine'>;

type TrinoResponse = { status: number, body: unknown };

// Well-formed, so that Trino looks it up instead of failing to parse it
const UNKNOWN_QUERY_ID = '20200101_000000_00000_aaaaa';

export class TrinoDriver extends PrestoDriver {
  public constructor(options: TrinoDriverConfiguration = {}) {
    super({ timezone: 'UTC', ...options, engine: 'trino' });
  }

  public static dialectClass() {
    return TrinoQuery;
  }

  /**
   * Checks that the coordinator is up and accepts the credentials, without
   * running a query: a periodic query would keep a cloud cluster from suspending.
   */
  public override async testConnection(): Promise<void> {
    if (this.useSelectTestConnection) {
      await this.testConnectionViaSelect();
      return;
    }

    const statement = await this.request('HEAD', '/v1/statement');

    if (statement.status === 200) {
      return;
    }

    // Trino before 469 and older gateways don't support the HEAD request, but they
    // also authenticate the lookup of a query, even of one that doesn't exist.
    // Unlike the HEAD response, this one has a body with the reason for a rejection.
    const queryInfo = await this.request('GET', `/v1/query/${UNKNOWN_QUERY_ID}`);
    const rejection = [queryInfo, statement].find(({ status }) => status === 401);

    if (rejection) {
      throw this.connectionTestError(rejection);
    }

    // Other statuses don't tell if the coordinator is up
    const info = await this.request('GET', '/v1/info');

    if (info.status !== 200) {
      throw this.connectionTestError(info);
    }
  }

  protected connectionTestError({ status, body }: TrinoResponse): Error {
    return new Error(`Connection test failed: ${status} ${STATUS_CODES[status] ?? ''}${body ? ` - ${body}` : ''}`);
  }

  /**
   * Sends a request with the client that runs the queries, so that both use the
   * same address, TLS options, credentials and headers.
   */
  protected request(method: string, path: string): Promise<TrinoResponse> {
    return new Promise((resolve, reject) => {
      const request = this.client.request({ method, path }, (error: NodeJS.ErrnoException | null, status?: number, body?: unknown) => {
        // The client also reports an error for a response without a JSON body, which is fine here
        if (status === undefined) {
          // The message is empty when every address of the host refuses the connection
          reject(new Error(`Connection test failed: ${error?.message || error?.code}`, { cause: error }));
        } else {
          resolve({ status, body });
        }
      });

      // The client doesn't report a response that breaks off, so the test would never end
      request.on('response', (response: IncomingMessage) => {
        response.on('close', () => reject(new Error('Connection test failed: the response broke off')));
      });
    });
  }
}
