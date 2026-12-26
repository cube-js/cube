import React from 'react';
import type { TimeDimension } from '@cubejs-client/core';

import QueryRenderer from './QueryRenderer';
import type { QueryRendererWithTotalsProps } from './types';

// Paging, sorting, the row count and ungrouped rows apply to the main query's rows, not to its one totals row
const withoutRowOptions = ({
  limit, offset, order, total, ungrouped, ...query
}: QueryRendererWithTotalsProps['query']) => query;

const QueryRendererWithTotals = ({ query, ...restProps }: QueryRendererWithTotalsProps) => (
  <QueryRenderer
    queries={{
      // `granularity: null` is sent to the API on purpose to get totals
      totals: {
        ...withoutRowOptions(query),
        dimensions: [],
        timeDimensions: query.timeDimensions
          ? query.timeDimensions.map(td => ({ ...td, granularity: null }) as unknown as TimeDimension)
          : undefined
      },
      main: query
    }}
    {...restProps}
  />
);

export default QueryRendererWithTotals;
