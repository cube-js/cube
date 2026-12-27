import { act, createElement } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { fetchCubeSchemaFormat, useCubeSchemaFormat } from '../rollup-designer/schema-format';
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

describe('useCubeSchemaFormat', () => {
  type Props = { cubeName: string | null; defaultSchemaFormat?: SchemaFormat; detect?: boolean };

  let container: HTMLDivElement;
  let root: Root;
  let current: ReturnType<typeof useCubeSchemaFormat>;
  // Pending responses by cube name, resolved by the test in any order
  let pending: Map<string, (format: string | null) => void>;
  let fetchMock: ReturnType<typeof vi.fn>;

  function Probe({ cubeName, defaultSchemaFormat, detect = true }: Props) {
    current = useCubeSchemaFormat(cubeName, { defaultSchemaFormat, detect });
    return null;
  }

  async function render(props: Props) {
    await act(async () => {
      root.render(createElement(Probe, props));
    });
  }

  async function respond(cubeName: string, format: string | null) {
    await act(async () => {
      pending.get(cubeName)!(format);
    });
  }

  beforeEach(() => {
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;
    pending = new Map();
    fetchMock = vi.fn((url: string) => new Promise((resolve) => {
      const cubeName = new URL(url, 'http://localhost').searchParams.get('cubeName')!;
      pending.set(cubeName, (format) => resolve({ ok: true, json: () => Promise.resolve({ format }) }));
    }));
    vi.stubGlobal('fetch', fetchMock);
    container = document.createElement('div');
    root = createRoot(container);
  });

  afterEach(async () => {
    await act(async () => root.unmount());
    vi.unstubAllGlobals();
  });

  it('starts on JavaScript and switches to the format of the cube\'s file', async () => {
    await render({ cubeName: 'orders' });
    expect(current[0]).toBe(SchemaFormat.js);

    await respond('orders', 'yaml');
    expect(current[0]).toBe(SchemaFormat.yaml);
  });

  it('stays on JavaScript when the format is unknown', async () => {
    await render({ cubeName: 'orders' });
    await respond('orders', null);

    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('does not ask without a cube', async () => {
    await render({ cubeName: null });

    expect(fetchMock).not.toHaveBeenCalled();
    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('does not ask when detection is off', async () => {
    await render({ cubeName: 'orders', detect: false });

    expect(fetchMock).not.toHaveBeenCalled();
    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('keeps the embedder\'s format without asking', async () => {
    await render({ cubeName: 'orders', defaultSchemaFormat: SchemaFormat.yaml });
    await render({ cubeName: 'line_items', defaultSchemaFormat: SchemaFormat.yaml });

    expect(fetchMock).not.toHaveBeenCalled();
    expect(current[0]).toBe(SchemaFormat.yaml);
  });

  it('keeps the user\'s choice when the answer comes later', async () => {
    await render({ cubeName: 'orders' });
    await act(async () => current[1](SchemaFormat.js));
    await respond('orders', 'yaml');

    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('stops asking once the user has chosen', async () => {
    await render({ cubeName: 'orders' });
    await respond('orders', 'yaml');
    await act(async () => current[1](SchemaFormat.js));
    await render({ cubeName: 'line_items' });

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('goes back to JavaScript when the next cube\'s format is unknown', async () => {
    await render({ cubeName: 'orders' });
    await respond('orders', 'yaml');
    await render({ cubeName: 'templated' });
    expect(current[0]).toBe(SchemaFormat.js);

    await respond('templated', null);

    expect(current[0]).toBe(SchemaFormat.js);
  });

  it('shows JavaScript while the next cube\'s answer is pending', async () => {
    await render({ cubeName: 'orders' });
    await respond('orders', 'yaml');
    await render({ cubeName: 'line_items' });

    expect(current[0]).toBe(SchemaFormat.js);

    await respond('line_items', 'yaml');
    expect(current[0]).toBe(SchemaFormat.yaml);
  });

  it('ignores a late answer for a previous cube', async () => {
    await render({ cubeName: 'orders' });
    await render({ cubeName: 'line_items' });
    await respond('line_items', 'js');
    await respond('orders', 'yaml');

    expect(fetchMock).toHaveBeenCalledTimes(2);
    expect(current[0]).toBe(SchemaFormat.js);
  });
});
