import { jest, expect, beforeAll, afterAll } from '@jest/globals';
import cubejs, { Query, CubeApi } from '@cubejs-client/core';
import fetch from 'node-fetch';
import WebSocketTransport from '@cubejs-client/ws-transport';

import { BirdBox } from '../src';
import { DEFAULT_SYSTEM_TOKEN, stopIfStarted } from './smoke-tests';

type QueryTestOptions = {
  name: string;
  ws?: true,
};

const asserts: [options: QueryTestOptions, query: Query][] = [
  // FIXME: Temporary commented out due to flaky results with new Cubestore
  // [
  //   { name: 'Rolling' },
  //   {
  //     measures: [
  //       'visitors.checkinsRollingTotal',
  //     ],
  //     dimensions: [
  //       'visitors.source'
  //     ],
  //     timezone: 'UTC',
  //     timeDimensions: [{
  //       dimension: 'visitors.createdAt',
  //       granularity: 'day',
  //       dateRange: ['2017-01-02', '2017-01-05']
  //     }],
  //     order: {
  //       'visitors.createdAt': 'asc',
  //       'visitors.source': 'asc'
  //     }
  //   }
  // ],
  [
    { name: 'Rolling with Quarter granularity' },
    {
      measures: [
        'visitors.checkinsRollingTotal',
      ],
      dimensions: [
        'visitors.source'
      ],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'visitors.createdAt',
        granularity: 'quarter',
        dateRange: ['2017-01-01', '2017-01-05']
      }],
      order: {
        'visitors.createdAt': 'asc',
        'visitors.source': 'asc'
      }
    }
  ],
  [
    { name: 'Rolling Mixed' },
    {
      measures: [
        'visitors.checkinsRollingTotal',
        'visitors.count',
        'visitors.checkinsRolling2day'
      ],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'visitors.createdAt',
        granularity: 'day',
        dateRange: ['2017-01-02', '2017-01-05']
      }],
      order: {
        'visitors.createdAt': 'asc'
      }
    }
  ],
  // FIXME: Temporary commented out due to flaky results with new Cubestore
  // [
  //   { name: 'Rolling Mixed With Dimension' },
  //   {
  //     measures: [
  //       'visitors.checkinsRollingTotal',
  //       'visitors.count',
  //       'visitors.checkinsRolling2day'
  //     ],
  //     dimensions: [
  //       'visitors.source'
  //     ],
  //     timezone: 'UTC',
  //     timeDimensions: [{
  //       dimension: 'visitors.createdAt',
  //       granularity: 'day',
  //       dateRange: ['2017-01-02', '2017-01-05']
  //     }],
  //     order: {
  //       'visitors.createdAt': 'asc',
  //       'visitors.source': 'asc'
  //     }
  //   }
  // ],
  [
    { name: 'Rolling Prev Period' },
    {
      measures: [
        'visitors.checkinsPrevMonth'
      ],
      dimensions: [
        'visitors.source'
      ],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'visitors.createdAt',
        granularity: 'day',
        dateRange: ['2017-02-02', '2017-02-05']
      }],
      order: {
        'visitors.createdAt': 'asc',
        'visitors.source': 'asc'
      }
    }
  ],
  [
    { name: 'Rolling Prev Period ratio' },
    {
      measures: [
        'visitors.currentMonthToPrevRatio'
      ],
      dimensions: [
        'visitors.source'
      ],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'visitors.createdAt',
        granularity: 'day',
        dateRange: ['2017-02-02', '2017-02-05']
      }],
      order: {
        'visitors.createdAt': 'asc',
        'visitors.source': 'asc'
      }
    }
  ],
  [
    { name: 'Rolling Mixed With Dimension No Granularity' },
    {
      measures: [
        'visitors.checkinsRollingTotal',
      ],
      dimensions: [
        'visitors.source'
      ],
      filters: [{
        member: 'visitors.source',
        operator: 'equals',
        values: ['some']
      }],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'visitors.createdAt',
        dateRange: ['2017-01-02', '2017-01-05']
      }],
      order: {
        'visitors.source': 'asc'
      }
    }
  ],
  [
    { name: 'Empty partitions' },
    {
      measures: [
        'EmptyHourVisitors.checkinsTotal'
      ],
      timezone: 'UTC',
      timeDimensions: [{
        dimension: 'EmptyHourVisitors.createdAt',
        granularity: 'day',
        dateRange: ['2017-01-02', '2022-01-05']
      }]
    }
  ]
];

// eslint-disable-next-line import/prefer-default-export
export function createBirdBoxTestCase(name: string, entrypoint: () => Promise<BirdBox>) {
  describe(name, () => {
    jest.setTimeout(60 * 5 * 1000);

    let birdbox: BirdBox;
    let httpClient: CubeApi;
    let _wsClient: CubeApi;
    let wsTransport: WebSocketTransport;

    // eslint-disable-next-line consistent-return
    beforeAll(async () => {
      // Fail fast
      try {
        birdbox = await entrypoint();

        httpClient = cubejs(async () => '', {
          apiUrl: birdbox.configuration.apiUrl,
        });

        wsTransport = new WebSocketTransport({
          apiUrl: birdbox.configuration.apiUrl,
        });
        _wsClient = cubejs(async () => '', {
          apiUrl: birdbox.configuration.apiUrl,
          transport: wsTransport,
        });
      } catch (e) {
        console.log(e);
        process.exit(1);
      }
    });

    // eslint-disable-next-line consistent-return
    afterAll(async () => {
      await stopIfStarted('wsTransport', wsTransport && (() => wsTransport.close()));

      await stopIfStarted('birdbox', birdbox);
    });

    it('Pre-aggregations API', async () => {
      const preAggs = await fetch(`${birdbox.configuration.playgroundUrl}/cubejs-system/v1/pre-aggregations`, {
        method: 'GET',
        headers: {
          Authorization: DEFAULT_SYSTEM_TOKEN
        },
      });
      console.log(await preAggs.json());
      expect(preAggs.status).toBe(200);
    });

    describe('HTTP Transport', () => {
      // eslint-disable-next-line no-restricted-syntax
      for (const [options, query] of asserts) {
        // eslint-disable-next-line no-loop-func
        it(`${options.name}`, async () => {
          const response = await httpClient.load(query);
          expect(response.rawData()).toMatchSnapshot(options.name);
        });
      }
    });
  });
}
