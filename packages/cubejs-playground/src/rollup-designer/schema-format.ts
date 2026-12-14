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
