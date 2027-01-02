import fetch, { RequestInit } from 'node-fetch';
import { Agent as HttpsAgent } from 'https';
import { PrestoDriver, PrestoDriverConfiguration } from '@cubejs-backend/prestodb-driver';
import { TrinoQuery } from '@cubejs-backend/schema-compiler';

export type TrinoDriverConfiguration = Omit<PrestoDriverConfiguration, 'engine'>;

// The same fallbacks `presto-client` uses for queries, so the connection test hits the same coordinator.
const DEFAULT_HOST = 'localhost';
const DEFAULT_PORT = 8080;

export class TrinoDriver extends PrestoDriver {
  public constructor(options: TrinoDriverConfiguration = {}) {
    super({ timezone: 'UTC', ...options, engine: 'trino' });
  }

  public static dialectClass() {
    return TrinoQuery;
  }

  // eslint-disable-next-line consistent-return
  public override async testConnection(): Promise<void> {
    if (this.useSelectTestConnection) {
      return this.testConnectionViaSelect();
    }

    const { host, port, ssl, basic_auth: basicAuth, custom_auth: customAuth, headers: extraHeaders } = this.config;
    const protocol = ssl ? 'https' : 'http';
    const url = `${protocol}://${host || DEFAULT_HOST}:${port || DEFAULT_PORT}/v1/info`;
    const headers: Record<string, string> = { ...extraHeaders };

    if (customAuth) {
      headers.Authorization = customAuth;
    } else if (basicAuth) {
      const { user, password } = basicAuth;
      const encoded = Buffer.from(`${user}:${password}`).toString('base64');
      headers.Authorization = `Basic ${encoded}`;
    }

    const requestInit: RequestInit = { method: 'GET', headers };

    if (ssl) {
      requestInit.agent = new HttpsAgent({ ...ssl });
    }

    const response = await fetch(url, requestInit);

    if (!response.ok) {
      const text = await response.text();
      throw new Error(`Connection test failed: ${response.status} ${response.statusText} - ${text}`);
    }
  }
}
