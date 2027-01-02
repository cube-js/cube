import React from 'react';
import { equals, toPairs, fromPairs } from 'ramda';
import { isQueryPresent } from '@cubejs-client/core';
import type { CubeApi, LoadMethodOptions, Query, ResultSet } from '@cubejs-client/core';

import CubeContext from './CubeContext';
import { areSameQueries, isSameQuery } from './utils';
import type {
  MutexObj,
  QueryRendererLoadState,
  QueryRendererProps,
  QueryRendererRenderProps,
  QueryRendererState,
} from './types';

/**
 * `<QueryRenderer />` a react component that accepts a query, fetches the given query, and uses the render prop to render the resulting data
 * @stickyTypes QueryRendererProps, QueryRendererRenderProps
 * @noInheritDoc
 */
export default class QueryRenderer extends React.Component<QueryRendererProps, QueryRendererState> {
  static contextType = CubeContext;

  context!: React.ContextType<typeof CubeContext>;

  static defaultProps = {
    cubeApi: null,
    query: null,
    render: null,
    queries: null,
    loadSql: null,
    updateOnlyOnStateChange: false,
    resetResultSetOnChange: true,
    cache: null,
  };

  // @deprecated use `isQueryPresent` from `@cubejs-client/core`
  static isQueryPresent(query: Query | Query[]) {
    return isQueryPresent(query);
  }

  constructor(props: QueryRendererProps) {
    super(props);
    this.state = {};
    this.mutexObj = {};
    this.queryRequestId = 0;
    this.queriesRequestId = 0;
  }

  componentDidMount() {
    const { query, queries } = this.props;
    if (query) {
      this.load(query);
    }
    if (queries) {
      this.loadQueries(queries);
    }
  }

  shouldComponentUpdate(nextProps: QueryRendererProps, nextState: QueryRendererState) {
    const {
      query, queries, render, cubeApi, loadSql, updateOnlyOnStateChange
    } = this.props;
    if (!updateOnlyOnStateChange) {
      return true;
    }
    return !isSameQuery(nextProps.query, query)
      || !areSameQueries(nextProps.queries, queries)
      || ((nextProps.render == null || render == null) && nextProps.render !== render)
      || nextProps.cubeApi !== cubeApi
      || nextProps.loadSql !== loadSql
      || !equals(nextState, this.state)
      || nextProps.updateOnlyOnStateChange !== updateOnlyOnStateChange;
  }

  componentDidUpdate(prevProps: QueryRendererProps) {
    const { query, queries } = this.props;
    const areQueriesRemoved = Boolean(prevProps.queries) && !queries;

    if (areQueriesRemoved) {
      // Drops the responses of the removed queries
      this.queriesRequestId += 1;
    }

    // `query` gives one result set and `queries` a map of them, so a switch
    // drops the previous result even without `resetResultSetOnChange`
    const resetResultSet = this.props.resetResultSetOnChange
      || Boolean(prevProps.queries) !== Boolean(queries);

    if (areQueriesRemoved || !isSameQuery(prevProps.query, query)) {
      this.load(query, resetResultSet);
    }

    if (queries && !areSameQueries(prevProps.queries, queries)) {
      this.loadQueries(queries, resetResultSet);
    }
  }

  // These sit after the lifecycle methods because `react/sort-comp` sorts
  // TypeScript field declarations into `everything-else`, which the configured
  // order puts after `lifecycle`. Runtime is unaffected: field initializers run
  // right after `super()`, so the constructor's assignments still win.
  private mutexObj: MutexObj;

  protected queryRequestId: number;

  protected queriesRequestId: number;

  cubeApi(): CubeApi {
    // eslint-disable-next-line react/destructuring-assignment
    return this.props.cubeApi || this.context && this.context.cubeApi;
  }

  load(query: Query | Query[], resetResultSet = this.props.resetResultSetOnChange) {
    const { resetResultSetOnChange, cache } = this.props;
    const isPresent = Boolean(query) && isQueryPresent(query);

    this.queryRequestId += 1;
    const requestId = this.queryRequestId;

    this.setState({
      isLoading: isPresent,
      error: null,
      sqlQuery: null,
      ...(resetResultSet ? { resultSet: null } : {})
    });

    if (!isPresent) {
      return;
    }

    const { loadSql } = this.props;
    const cubeApi = this.cubeApi();

    const loadOptions: LoadMethodOptions = {
      mutexObj: this.mutexObj,
      mutexKey: 'query',
      ...(cache ? { cache } : {}),
    };

    // A request can finish after the query has changed or become empty
    const finish = (state: QueryRendererState) => {
      if (requestId === this.queryRequestId) {
        this.setState({ ...state, isLoading: false });
      }
    };
    const fail = (error: QueryRendererState['error']) => finish({
      ...(resetResultSetOnChange ? { resultSet: null } : {}),
      error,
    });

    if (loadSql === 'only') {
      cubeApi.sql(query, { mutexObj: this.mutexObj, mutexKey: 'sql' })
        .then(sqlQuery => finish({ sqlQuery, error: null }))
        .catch(fail);
    } else if (loadSql) {
      Promise.all([
        cubeApi.sql(query, { mutexObj: this.mutexObj, mutexKey: 'sql' }),
        cubeApi.load(query, loadOptions)
      ]).then(([sqlQuery, resultSet]) => finish({ sqlQuery, resultSet, error: null }))
        .catch(fail);
    } else {
      cubeApi.load(query, loadOptions)
        .then(resultSet => finish({ resultSet, error: null }))
        .catch(fail);
    }
  }

  loadQueries(
    queries?: { [key: string]: Query },
    resetResultSet = this.props.resetResultSetOnChange
  ) {
    const cubeApi = this.cubeApi();
    const { resetResultSetOnChange, cache } = this.props;

    this.queriesRequestId += 1;
    const requestId = this.queriesRequestId;

    this.setState({
      isLoading: true,
      ...(resetResultSet ? { resultSet: null } : {}),
      error: null
    });

    const resultPromises = Promise.all(toPairs(queries as { [key: string]: Query }).map(
      ([name, query]) => cubeApi.load(query, {
        mutexObj: this.mutexObj,
        mutexKey: name,
        ...(cache ? { cache } : {}),
      }).then((r): [string, ResultSet] => [name, r])
    ));

    // Requests can finish after the queries have changed
    const finish = (state: QueryRendererState) => {
      if (requestId === this.queriesRequestId) {
        this.setState({ ...state, isLoading: false });
      }
    };

    resultPromises
      .then(resultSet => finish({ resultSet: fromPairs(resultSet), error: null }))
      .catch(error => finish({
        ...(resetResultSetOnChange ? { resultSet: null } : {}),
        error,
      }));
  }

  render() {
    const {
      error, queries, resultSet, isLoading, sqlQuery
    } = this.state;
    const { render } = this.props;

    const loadState: QueryRendererLoadState = {
      error: error ? new Error(error.response?.plainError || error.message || error.toString()) : null,
      resultSet: queries ? (resultSet || {}) : resultSet,
      loadingState: { isLoading },
      sqlQuery
    };

    if (render) {
      // The prop is declared as returning `void` for backwards compatibility,
      // while what it returns is what gets rendered
      return render(loadState as QueryRendererRenderProps) as React.ReactNode;
    }

    return null;
  }
}
