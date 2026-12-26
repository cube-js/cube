import { CubeApi, Query, TransformedQuery } from '@cubejs-client/core';
import { AvailableMembers, useCubeMeta, useDryRun } from '@cubejs-client/react';
import {
  createContext,
  ReactNode,
  useContext,
  useEffect,
  useState,
} from 'react';

import { useToggle } from '../hooks';
import { SchemaFormat } from '../types';
import { RollupDesignerModal } from './components/RollupDesignerModal';

type RollupDesignerContextValue = {
  error: Error | null;
  isLoading: boolean;
  isModalOpen: boolean;
  toggleModal: (isOpen?: boolean) => void;
  memberTypeCubeMap: AvailableMembers;
  query: Query | null;
  setQuery: (query: Query | null) => void;
  transformedQuery: TransformedQuery | null;
  setTransformedQuery: (transformedQuery: TransformedQuery | null) => void;
  // When not set, the Rollup Designer picks the format of the cube's file
  defaultSchemaFormat?: SchemaFormat
};

export const Context = createContext<RollupDesignerContextValue>(
  {} as RollupDesignerContextValue
);

type ContextProps = {
  apiUrl: string;
  children: ReactNode;
  cubeApi?: CubeApi;
  token?: string;
  defaultSchemaFormat?: SchemaFormat
};

export function RollupDesignerContext({
  cubeApi,
  children,
  ...props
}: ContextProps) {
  const [isModalOpen, toggleModal] = useToggle();
  const [error, setError] = useState<Error | null>(null);
  const [query, setQuery] = useState<Query | null>(null);
  const [transformedQuery, setTransformedQuery] = useState<TransformedQuery | null>(null);
  const [memberTypeCubeMap, setMemberTypeCubeMap] = useState<AvailableMembers>({
    measures: [],
    dimensions: [],
    segments: [],
    timeDimensions: [],
  });

  const metaResult = useCubeMeta({
    skip: !isModalOpen,
    cubeApi,
  });
  const dryRunResult = useDryRun(query as Query, {
    skip: !isModalOpen || !query,
    cubeApi,
  });

  useEffect(() => {
    const { isLoading, error: metaError, response } = metaResult;

    if (!isLoading) {
      if (response) {
        setMemberTypeCubeMap(response.membersGroupedByCube());
      } else if (metaError) {
        setError(metaError);
      }
    }
  }, [metaResult.isLoading]);

  useEffect(() => {
    const { isLoading, error: dryRunError, response } = dryRunResult;

    if (!isLoading) {
      if (response) {
        setTransformedQuery(response.transformedQueries[0]);
      } else if (dryRunError) {
        setError(dryRunError);
      }
    }
  }, [dryRunResult.isLoading]);

  function reset() {
    setTransformedQuery(null);
    setError(null);
  }

  return (
    <Context.Provider
      value={{
        isLoading: metaResult.isLoading || dryRunResult.isLoading,
        isModalOpen,
        toggleModal,
        query,
        setQuery,
        transformedQuery,
        setTransformedQuery,
        memberTypeCubeMap,
        error,
        defaultSchemaFormat: props.defaultSchemaFormat
      }}
    >
      {children}

      <RollupDesignerModal apiUrl={props.apiUrl} token={props.token} onAfterClose={reset} />
    </Context.Provider>
  );
}

export function useRollupDesignerContext() {
  return useContext(Context);
}
