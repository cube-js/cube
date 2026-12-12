import React from 'react';

import QueryRenderer from './QueryRenderer';
import type { QueryRendererWithTotalsProps } from './types';

const QueryRendererWithTotals = ({ query, ...restProps }: QueryRendererWithTotalsProps) => (
  <QueryRenderer
    queries={{
      totals: {
        ...query,
        dimensions: [],
        // Without a granularity, a time dimension filters by its date range but doesn't group
        timeDimensions: query.timeDimensions?.map(({ granularity, ...td }) => td)
      },
      main: query
    }}
    {...restProps}
  />
);

export default QueryRendererWithTotals;
