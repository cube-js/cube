import { useCallback, useEffect, useRef, useState } from 'react';

import { request } from '../shared/request';
import { SchemaFormat } from '../types';

/**
 * Asks the dev server for the format of the file that defines the cube.
 * Resolves to `null` when the format is unknown, so the caller keeps its default.
 */
export async function fetchCubeSchemaFormat(cubeName: string): Promise<SchemaFormat | null> {
  try {
    const { ok, json } = await request(
      `/playground/schema/format?cubeName=${encodeURIComponent(cubeName)}`
    );

    if (ok && Object.values<string>(SchemaFormat).includes(json?.format)) {
      return json.format as SchemaFormat;
    }
  } catch {
    // Older servers don't have the endpoint
  }

  return null;
}

type UseCubeSchemaFormatOptions = {
  // Set by the embedder; detection is skipped when present
  defaultSchemaFormat?: SchemaFormat;
  detect: boolean;
};

/**
 * The format of the rollup definition: the embedder's or the user's choice when there is one,
 * otherwise the format of the cube's file, otherwise JavaScript.
 */
export function useCubeSchemaFormat(
  cubeName: string | null,
  { defaultSchemaFormat, detect }: UseCubeSchemaFormatOptions
) {
  const [schemaFormat, setSchemaFormat] = useState<SchemaFormat>(
    defaultSchemaFormat ?? SchemaFormat.js
  );
  const isChosen = useRef<boolean>(defaultSchemaFormat != null);

  useEffect(() => {
    if (!detect || !cubeName || isChosen.current) {
      return undefined;
    }

    let active = true;

    // Until the answer comes, the previous cube's format would be wrong for this one
    setSchemaFormat(SchemaFormat.js);

    fetchCubeSchemaFormat(cubeName).then((format) => {
      if (active && !isChosen.current) {
        setSchemaFormat(format ?? SchemaFormat.js);
      }
    });

    return () => {
      active = false;
    };
  }, [cubeName, detect]);

  const chooseSchemaFormat = useCallback((format: SchemaFormat) => {
    isChosen.current = true;
    setSchemaFormat(format);
  }, []);

  return [schemaFormat, chooseSchemaFormat] as const;
}
