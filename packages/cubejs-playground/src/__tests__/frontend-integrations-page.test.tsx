import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';

import { AppContextProvider } from '../components/AppContext';
import { FrontendIntegrationsPage } from '../pages/FrontendIntegrations/FrontendIntegrationsPage';

const { cubeFactory } = vi.hoisted(() => ({ cubeFactory: vi.fn() }));

vi.mock('@cubejs-client/core', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@cubejs-client/core')>();

  return { ...actual, default: cubeFactory };
});

(globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

describe('FrontendIntegrationsPage', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeAll(() => {
    // antd needs matchMedia, and rc-table getComputedStyle with a pseudo-element, which jsdom lacks
    const getComputedStyle = window.getComputedStyle.bind(window);

    vi.spyOn(window, 'getComputedStyle').mockImplementation((elt: Element) => getComputedStyle(elt));
    vi.stubGlobal('matchMedia', (query: string) => ({
      matches: false,
      media: query,
      onchange: null,
      addListener: () => undefined,
      removeListener: () => undefined,
      addEventListener: () => undefined,
      removeEventListener: () => undefined,
      dispatchEvent: () => false,
    }));
  });

  afterAll(() => {
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  beforeEach(() => {
    cubeFactory.mockReset();
    cubeFactory.mockReturnValue({
      meta: () => Promise.resolve({
        meta: {
          cubes: [
            {
              name: 'customers',
              type: 'cube',
              public: true,
              measures: [{ name: 'customers.total', type: 'number', public: true }],
              dimensions: [{ name: 'customers.city', type: 'string', public: true }],
            },
          ],
        },
      }),
    });

    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });

  async function render() {
    await act(async () => {
      root.render(
        <AppContextProvider playgroundContext={{ cubejsToken: 'dev-token', basePath: '/cubejs-api' }}>
          <FrontendIntegrationsPage />
        </AppContextProvider>
      );
    });
  }

  it('shows snippets that query a member of the current model with the Playground token', async () => {
    await render();

    const text = container.textContent || '';
    const { origin } = window.location;

    expect(cubeFactory).toHaveBeenCalledWith('dev-token', { apiUrl: `${origin}/cubejs-api/v1` });
    expect(text).not.toContain('LineItems');
    expect(text).toContain('Authorization: dev-token');
    expect(text).toContain(`query={"measures":["customers.total"]}`);
    expect(text).toContain(`{"query":"{ cube { customers { total } } }"}`);
    expect(text).toContain(`${origin}/cubejs-api/graphql`);
  }, 30_000);
});
