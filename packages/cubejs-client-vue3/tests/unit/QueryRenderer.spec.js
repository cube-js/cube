import { mount, flushPromises } from '@vue/test-utils';
import { h } from 'vue';

import QueryRenderer from '../../src/QueryRenderer';
import fetchMock, { load, multiLoad, sql } from './__mocks__/responses';
import { createCubeApi } from './utils';

// Records each request's method and a copy of its query, since the component
// passes the reactive query object itself, which later changes in place
function mockRequests(cube, body, status) {
  const requests = [];
  jest.spyOn(cube, 'request').mockImplementation((method, params) => {
    requests.push({ method, query: JSON.parse(JSON.stringify(params.query)) });
    return fetchMock(body, status)();
  });
  return requests;
}

const loadedMeasures = (requests) => requests.map(({ query }) => query.measures);

describe('QueryRenderer.vue', () => {
  describe('Loads single query from api', () => {
    it('Loads empty state', () => {
      const cube = createCubeApi();
      jest.spyOn(cube, 'request').mockImplementation(fetchMock(load));

      const wrapper = mount(QueryRenderer, {
        props: {
          query: {},
          cubeApi: cube,
        },
        slots: {
          empty: h(`div`, {}, `i'm empty`),
        },
      });

      expect(wrapper.text()).toContain(`i'm empty`);
      expect(cube.request.mock.calls.length).toBe(0);
    });

    it('Loads error state', async () => {
      const cube = createCubeApi();
      jest.spyOn(cube, 'request').mockImplementation(fetchMock({ error: 'error message' }, 400));

      const wrapper = mount(QueryRenderer, {
        props: {
          query: {
            measures: ['Stories.count'],
          },
          cubeApi: cube,
        },
        slots: {
          error: (props) => h(`div`, {}, `${props.error}`),
        },
      });

      await flushPromises();
      expect(wrapper.text()).toContain('error');
      expect(cube.request.mock.calls.length).toBe(1);
    });

    it('Loads resultSet', async () => {
      const cube = createCubeApi();
      jest.spyOn(cube, 'request').mockImplementation(fetchMock(load));

      const wrapper = mount(QueryRenderer, {
        props: {
          query: {
            measures: ['Stories.count'],
          },
          cubeApi: cube,
        },
        slots: {
          default: h(`div`, {}, 'Result set is loaded'),
        },
      });

      await flushPromises();
      expect(wrapper.text()).toContain('Result set is loaded');
      expect(cube.request.mock.calls.length).toBe(1);
    });
  });

  describe('Reloads when the query changes', () => {
    const mountWithQuery = (query) => {
      const cube = createCubeApi();
      const requests = mockRequests(cube, multiLoad);

      const parent = mount({
        components: { QueryRenderer },
        template: `
          <query-renderer :cube-api="cubeApi" :query="query" v-slot="{ resultSet }">
            <span class="loaded">{{ resultSet ? 'loaded' : '' }}</span>
          </query-renderer>
        `,
        data: () => ({ cubeApi: cube, query }),
      });

      return { requests, parent };
    };

    it('reloads when a field of the query object changes in place', async () => {
      const { requests, parent } = mountWithQuery({ measures: ['Users.count'] });
      await flushPromises();

      parent.vm.query.measures.push('Users.total');
      await flushPromises();

      parent.vm.query.dimensions = ['Users.city'];
      await flushPromises();

      expect(requests.map(({ query }) => query)).toEqual([
        { measures: ['Users.count'] },
        { measures: ['Users.count', 'Users.total'] },
        { measures: ['Users.count', 'Users.total'], dimensions: ['Users.city'] },
      ]);
      expect(parent.find('.loaded').text()).toBe('loaded');
    });

    it('does not reload when a field is set in place to an equal value', async () => {
      const { requests, parent } = mountWithQuery({ measures: ['Users.count'] });
      await flushPromises();

      parent.vm.query.measures = ['Users.count'];
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([['Users.count']]);
    });

    it('reloads when the query object is replaced with a different query', async () => {
      const { requests, parent } = mountWithQuery({ measures: ['Users.count'] });
      await flushPromises();

      parent.vm.query = { measures: ['Users.total'] };
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([['Users.count'], ['Users.total']]);
    });

    it('does not reload when the query object is replaced with an equal query', async () => {
      const { requests, parent } = mountWithQuery({ measures: ['Users.count'] });
      await flushPromises();

      parent.vm.query = { measures: ['Users.count'] };
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([['Users.count']]);
    });
  });

  describe('Loads named queries', () => {
    const queries = {
      first: { measures: ['Users.count'] },
      second: { measures: ['Users.total'] },
    };

    const mountWithQueries = (props, slots = { empty: () => h('div', {}, 'empty') }) => {
      const cube = createCubeApi();
      const requests = mockRequests(cube, multiLoad);

      const wrapper = mount(QueryRenderer, {
        props: { cubeApi: cube, ...props },
        slots: {
          default: ({ resultSet }) => h('div', {}, Object.keys(resultSet || {}).join(',')),
          ...slots,
        },
      });

      return { requests, wrapper };
    };

    it('loads them on mount', async () => {
      const { requests, wrapper } = mountWithQueries({ queries });
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([['Users.count'], ['Users.total']]);
      expect(wrapper.text()).toBe('first,second');
    });

    it('loads nothing on mount for an empty object', async () => {
      const { requests, wrapper } = mountWithQueries({ queries: {} });
      await flushPromises();

      expect(requests).toEqual([]);
      expect(wrapper.text()).toBe('empty');
    });

    it('reloads them when cubeApi changes', async () => {
      const { requests, wrapper } = mountWithQueries({ queries });
      await flushPromises();

      const nextCube = createCubeApi();
      const nextRequests = mockRequests(nextCube, multiLoad);
      await wrapper.setProps({ cubeApi: nextCube });
      await flushPromises();

      expect(requests).toHaveLength(2);
      expect(loadedMeasures(nextRequests)).toEqual([['Users.count'], ['Users.total']]);
      expect(wrapper.text()).toBe('first,second');
    });

    it('loads nothing on mount while a named query has no members', async () => {
      const { requests, wrapper } = mountWithQueries({ queries: { ...queries, third: {} } });
      await flushPromises();

      expect(requests).toEqual([]);
      expect(wrapper.text()).toBe('empty');
    });

    it('reloads them when chartType changes', async () => {
      const { requests, wrapper } = mountWithQueries({ queries, chartType: 'line' });
      await flushPromises();

      await wrapper.setProps({ chartType: 'bar' });
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([
        ['Users.count'], ['Users.total'],
        ['Users.count'], ['Users.total'],
      ]);
    });

    it('renders their results with loadSql="only", which they ignore', async () => {
      const { requests, wrapper } = mountWithQueries({ queries, loadSql: 'only' });
      await flushPromises();

      expect(requests.map(({ method }) => method)).toEqual(['load', 'load']);
      expect(wrapper.text()).toBe('first,second');
    });

    it('reloads them on refetch', async () => {
      let refetch;
      const { requests } = mountWithQueries({ queries }, {
        default: (props) => {
          ({ refetch } = props);
          return h('div');
        },
      });
      await flushPromises();

      await refetch();
      await flushPromises();

      expect(loadedMeasures(requests)).toEqual([
        ['Users.count'], ['Users.total'],
        ['Users.count'], ['Users.total'],
      ]);
    });
  });

  describe('Loads only the SQL with loadSql="only"', () => {
    const mountSqlOnly = (slots) => {
      const cube = createCubeApi();
      const requests = mockRequests(cube, sql);

      const wrapper = mount(QueryRenderer, {
        props: {
          query: { measures: ['Users.count'] },
          loadSql: 'only',
          cubeApi: cube,
        },
        slots,
      });

      return { cube, requests, wrapper };
    };

    it.each([
      ['an empty slot', { empty: () => h('div', {}, 'empty') }],
      ['an error slot', { error: () => h('div', {}, 'error') }],
      ['only the default slot', {}],
    ])('passes sqlQuery to the default slot with %s', async (_, slots) => {
      const { requests, wrapper } = mountSqlOnly({
        ...slots,
        default: ({ resultSet, sqlQuery }) => h('div', {}, `${sqlQuery && sqlQuery.sql()} ${resultSet}`),
      });

      await flushPromises();
      expect(requests.map(({ method }) => method)).toEqual(['sql']);
      expect(wrapper.text()).toBe('SELECT count(*) FROM users null');
    });

    it('does not pass the previous query\'s SQL to the error slot', async () => {
      const { cube, wrapper } = mountSqlOnly({
        default: ({ sqlQuery }) => h('div', {}, sqlQuery.sql()),
        error: ({ sqlQuery }) => h('div', {}, `error, sqlQuery: ${sqlQuery}`),
      });
      await flushPromises();
      expect(wrapper.text()).toBe('SELECT count(*) FROM users');

      mockRequests(cube, { error: 'error message' }, 400);
      await wrapper.setProps({ query: { measures: ['Users.total'] } });
      await flushPromises();
      expect(wrapper.text()).toBe('error, sqlQuery: undefined');
    });
  });

  describe('Loads the SQL and the result with loadSql', () => {
    it('passes both to the default slot', async () => {
      const cube = createCubeApi();
      const requests = [];
      jest.spyOn(cube, 'request').mockImplementation((method) => {
        requests.push(method);
        return fetchMock(method === 'sql' ? sql : multiLoad)();
      });

      const wrapper = mount(QueryRenderer, {
        props: { query: { measures: ['Users.count'] }, loadSql: true, cubeApi: cube },
        slots: {
          default: ({ resultSet, sqlQuery }) => h('div', {}, `${sqlQuery.sql()}, rows: ${resultSet.rawData().length}`),
          empty: () => h('div', {}, 'empty'),
        },
      });
      await flushPromises();

      expect(requests).toEqual(['sql', 'load']);
      expect(wrapper.text()).toBe(`SELECT count(*) FROM users, rows: ${load.data.length}`);
    });
  });

  describe('Keeps the latest result when loads overlap', () => {
    const sqlFor = (params) => [{ sql: { sql: [`SQL for ${params.query.measures}`, []] } }];

    // Holds each response until the test releases it, so responses can arrive out of order
    const mockHeldRequests = (cube, respond = sqlFor) => {
      const held = [];
      jest.spyOn(cube, 'request').mockImplementation((method, params) => {
        const [body, status, failure] = respond(params, held.length);
        let release;
        const released = new Promise((resolve) => { release = resolve; });
        held.push(release);
        return {
          async subscribe(callback) {
            await released;
            if (failure) {
              throw failure;
            }
            return fetchMock(body, status)().subscribe(callback);
          },
        };
      });
      return held;
    };

    it('shows the later query\'s result when the earlier load finishes last', async () => {
      const cube = createCubeApi();
      const held = mockHeldRequests(cube);

      const wrapper = mount(QueryRenderer, {
        props: {
          query: { measures: ['Users.count'] },
          loadSql: 'only',
          cubeApi: cube,
        },
        slots: {
          default: ({ sqlQuery }) => h('div', {}, sqlQuery.sql()),
          empty: () => h('div', {}, 'empty'),
        },
      });
      await flushPromises();

      await wrapper.setProps({ query: { measures: ['Users.total'] } });
      await flushPromises();
      expect(held).toHaveLength(2);

      held[1]();
      await flushPromises();
      expect(wrapper.text()).toBe('SQL for Users.total');

      held[0]();
      await flushPromises();
      expect(wrapper.text()).toBe('SQL for Users.total');
    });

    it('keeps loading until the later query loads when the earlier load finishes first', async () => {
      const cube = createCubeApi();
      const held = mockHeldRequests(cube, () => [multiLoad]);

      const wrapper = mount(QueryRenderer, {
        props: { query: { measures: ['Users.count'] }, cubeApi: cube },
        slots: {
          default: ({ resultSet }) => h('div', {}, `rows: ${resultSet.rawData().length}`),
          empty: () => h('div', {}, 'empty'),
        },
      });
      await flushPromises();

      await wrapper.setProps({ query: { measures: ['Users.total'] } });
      await flushPromises();
      held[0]();
      await flushPromises();
      expect(wrapper.vm.loading).toBe(true);
      expect(wrapper.text()).toBe('empty');

      held[1]();
      await flushPromises();
      expect(wrapper.vm.loading).toBe(false);
      expect(wrapper.text()).toBe(`rows: ${load.data.length}`);
    });

    it('ignores a network failure of the earlier load when it finishes last', async () => {
      const cube = createCubeApi();
      const held = mockHeldRequests(cube, (params, index) => (index === 0 ? [{}, 200, new Error('network down')] : sqlFor(params)));

      const wrapper = mount(QueryRenderer, {
        props: {
          query: { measures: ['Users.count'] },
          loadSql: 'only',
          cubeApi: cube,
        },
        slots: {
          default: ({ sqlQuery }) => h('div', {}, sqlQuery.sql()),
          error: ({ error }) => h('div', {}, `${error}`),
        },
      });
      await flushPromises();

      await wrapper.setProps({ query: { measures: ['Users.total'] } });
      await flushPromises();
      held[1]();
      await flushPromises();
      held[0]();
      await flushPromises();

      expect(wrapper.text()).toBe('SQL for Users.total');
    });

    it('keeps the later named queries\' results when the earlier ones finish last', async () => {
      const cube = createCubeApi();
      const held = mockHeldRequests(cube, () => [multiLoad]);

      const wrapper = mount(QueryRenderer, {
        props: { queries: { first: { measures: ['Users.count'] } }, cubeApi: cube },
        slots: {
          default: ({ resultSet }) => h('div', {}, Object.entries(resultSet)
            .map(([name, result]) => `${name}: ${result ? 'loaded' : result}`).join(', ')),
          empty: () => h('div', {}, 'empty'),
        },
      });
      await flushPromises();

      await wrapper.setProps({ queries: { first: { measures: ['Users.total'] } } });
      await flushPromises();
      held[1]();
      await flushPromises();
      held[0]();
      await flushPromises();

      expect(wrapper.text()).toBe('first: loaded');
    });
  });
});
