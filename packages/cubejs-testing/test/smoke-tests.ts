// eslint-disable-next-line import/no-extraneous-dependencies
import { expect } from '@jest/globals';
import { CubeApi } from '@cubejs-client/core';
import { sign } from 'jsonwebtoken';
import fetch from 'node-fetch';
import { BirdBox, PLAYGROUND_AUTH_SECRET } from '../src';

export const DEFAULT_CONFIG = {
  CUBEJS_DEV_MODE: 'true',
  CUBEJS_WEB_SOCKETS: 'false',
  CUBEJS_EXTERNAL_DEFAULT: 'true',
  CUBEJS_SCHEDULED_REFRESH_DEFAULT: 'false',
  CUBEJS_REFRESH_WORKER: 'false',
  CUBEJS_ROLLUP_ONLY: 'false',
  CUBEJS_API_SECRET: 'secret',
};

export const DEFAULT_API_TOKEN = sign({}, DEFAULT_CONFIG.CUBEJS_API_SECRET, {
  expiresIn: '2 days'
});

export const DEFAULT_SYSTEM_TOKEN = sign({ scope: ['dev-token'] }, PLAYGROUND_AUTH_SECRET, {
  expiresIn: '2 days'
});

export const JEST_BEFORE_ALL_DEFAULT_TIMEOUT = 2 * 60 * 1000;
export const JEST_AFTER_ALL_DEFAULT_TIMEOUT = 60 * 1000;

export async function testQueryMeasure(client: CubeApi) {
  const response = await client.load({
    measures: [
      'Orders.totalAmount',
    ],
  });
  expect(response.rawData()).toMatchSnapshot('query');
}

export async function graphqlRequest(birdbox: BirdBox, authorization: string, query: string): Promise<any> {
  const baseUrl = birdbox.configuration.apiUrl.replace('/cubejs-api/v1', '');
  const res = await fetch(`${baseUrl}/cubejs-api/graphql`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: authorization,
    },
    body: JSON.stringify({ query }),
  });
  return res.json();
}

interface Stoppable {
  stop(): Promise<unknown>;
}

type Teardown = Stoppable | (() => Promise<unknown>);

export async function stopIfStarted(name: string, resource: Teardown | undefined) {
  if (!resource) {
    console.warn(`[smoke] ${name} was never started, nothing to stop`);
    return;
  }

  try {
    await (typeof resource === 'function' ? resource() : resource.stop());
  } catch (e) {
    console.warn(`[smoke] failed to stop ${name}:`, e);
  }
}
