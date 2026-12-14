import { afterEach, describe, expect, it, vi } from 'vitest';

import { fetchCubeSchemaFormat } from '../rollup-designer/schema-format';
import { SchemaFormat } from '../types';

function mockFetch(ok: boolean, body: unknown) {
  const fetchMock = vi.fn().mockResolvedValue({
    ok,
    json: () => Promise.resolve(body),
  });
  vi.stubGlobal('fetch', fetchMock);

  return fetchMock;
}

describe('fetchCubeSchemaFormat', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('asks the dev server about the cube', async () => {
    const fetchMock = mockFetch(true, { format: 'yaml' });

    await fetchCubeSchemaFormat('line items');

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(fetchMock.mock.calls[0][0]).toBe('/playground/schema/format?cubeName=line%20items');
  });

  it.each([
    ['yaml', SchemaFormat.yaml],
    ['js', SchemaFormat.js],
  ])('returns the %s format the server reports', async (format, expected) => {
    mockFetch(true, { format });

    expect(await fetchCubeSchemaFormat('orders')).toBe(expected);
  });

  it.each([
    ['an unknown format', true, { format: null }],
    ['a format the designer does not support', true, { format: 'python' }],
    ['a failed response', false, { format: 'yaml', error: 'cubeName is required' }],
  ])('returns null for %s', async (_, ok, body) => {
    mockFetch(ok, body);

    expect(await fetchCubeSchemaFormat('orders')).toBeNull();
  });

  it('returns null when the request fails', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('Network error')));

    expect(await fetchCubeSchemaFormat('orders')).toBeNull();
  });
});
