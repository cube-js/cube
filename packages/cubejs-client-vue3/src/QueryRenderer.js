import { toPairs, fromPairs, clone } from 'ramda';
import { isQueryPresent, areQueriesEqual } from '@cubejs-client/core';
import { h as createElement } from 'vue';

export default {
  props: {
    query: {
      type: [Object, Array],
      default: () => ({}),
    },
    // TODO: validate with current react implementation
    queries: {
      type: Object,
    },
    loadSql: {
      required: false,
    },
    cubeApi: {
      type: Object,
      required: true,
    },
    builderProps: {
      type: Object,
      required: false,
      default: () => ({}),
    },
    chartType: {
      type: String,
      required: false,
    },
  },
  data() {
    return {
      mutexObj: {},
      // Identifies the latest load, so an earlier one that finishes later is ignored
      loadId: 0,
      error: undefined,
      resultSet: undefined,
      loading: false,
      sqlQuery: undefined,
    };
  },
  computed: {
    // A copy of the query as it was, so an in-place change can be compared with it
    queryCopy() {
      return clone(this.query);
    },
  },
  async mounted() {
    await this.reload();
  },
  render() {
    const { $slots, resultSet, error, loading, sqlQuery } = this;
    // With loadSql="only" a query loads only its SQL, and resultSet stays null
    const loaded = resultSet || (this.loadSql === 'only' && sqlQuery);
    const empty = createElement('div', {});
    let slot = this.$slots.empty ? this.$slots.empty() : empty;
    let controls = createElement('div', {});
    const onlyDefault = !('empty' in this.$slots) && !('error' in this.$slots);

    if ($slots.builder && this.builderProps.measures) {
      controls = $slots.builder({ ...this.builderProps });
    }

    if ((!loading && loaded && !error) || onlyDefault) {
      let slotProps = {
        resultSet,
        sqlQuery,
        query: this.builderProps.query || this.query,
      };

      if (onlyDefault) {
        slotProps = {
          loading,
          error,
          refetch: this.reload,
          ...this.builderProps,
          ...slotProps,
        };
      }
      slot = $slots.default ? $slots.default(slotProps) : slot;
    } else if (error) {
      slot = $slots.error ? $slots.error({ error, sqlQuery }) : slot;
    }

    return createElement('div', {}, [controls, slot]);
  },
  methods: {
    async reload() {
      if (isQueryPresent(this.query)) {
        await this.load();
      } else if (this.areQueriesPresent()) {
        await this.loadQueries();
      }
    },
    areQueriesPresent() {
      const queries = Object.values(this.queries || {});
      return queries.length > 0 && isQueryPresent(queries);
    },
    async load() {
      const { query } = this;

      if (!isQueryPresent(query)) {
        return;
      }

      const loadId = ++this.loadId;
      const options = (mutexKey) => ({ mutexObj: this.mutexObj, mutexKey });

      try {
        this.loading = true;
        this.error = null;
        this.resultSet = null;
        this.sqlQuery = undefined;

        if (this.loadSql) {
          const sqlQuery = await this.cubeApi.sql(query, options('sql'));
          if (loadId !== this.loadId) {
            return;
          }
          this.sqlQuery = sqlQuery;
        }

        if (this.loadSql !== 'only') {
          const resultSet = await this.cubeApi.load(query, options('query'));
          if (loadId !== this.loadId) {
            return;
          }
          this.resultSet = resultSet;
        }

        this.loading = false;
      } catch (error) {
        if (loadId !== this.loadId) {
          return;
        }
        this.error = error;
        this.resultSet = undefined;
        this.loading = false;
      }
    },
    async loadQueries() {
      const { queries } = this;
      const loadId = ++this.loadId;

      try {
        this.error = undefined;
        this.loading = true;

        const results = await Promise.all(
          toPairs(queries).map(([name, query]) => this.cubeApi
            .load(query, {
              mutexObj: this.mutexObj,
              mutexKey: name,
            })
            .then((r) => [name, r]))
        );
        if (loadId !== this.loadId) {
          return;
        }

        this.resultSet = fromPairs(results);
        this.loading = false;
      } catch (error) {
        if (loadId !== this.loadId) {
          return;
        }
        this.error = error;
        this.loading = false;
      }
    },
  },
  watch: {
    loading(loading) {
      if (loading === false) {
        this.$emit('queryStatus', {
          isLoading: false,
          error: this.error,
          resultSet: this.resultSet,
        });
      } else {
        this.$emit('queryStatus', { isLoading: true });
      }
    },
    cubeApi() {
      this.reload();
    },
    chartType() {
      this.reload();
    },
    queryCopy(query, prevQuery) {
      if (!areQueriesEqual(query, prevQuery)) {
        this.load();
      }
    },
    queries: {
      handler(val) {
        if (val) {
          this.loadQueries();
        }
      },
      deep: true,
    },
  },
};
