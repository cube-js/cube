import { ContextReads } from '../../src/adapter/ContextReads';

describe('ContextReads', () => {
  const read = (contextSymbols: Record<string, unknown>, render: (symbols: Record<string, Record<string, unknown>>) => unknown) => {
    const reads = new ContextReads(contextSymbols);
    render(reads.recordingContextSymbols() as Record<string, Record<string, unknown>>);
    return reads.readPaths();
  };

  it('keys a check that an object is there by its type, not its values', () => {
    const paths = read({ securityContext: { tenant: { id: 1 } } }, symbols => !!symbols.securityContext.tenant);
    const key = (securityContext: unknown) => ContextReads.valuesKey({ securityContext }, paths);

    expect(key({ tenant: { id: 2 } })).toEqual(key({ tenant: { id: 1 } }));
    expect(key({})).not.toEqual(key({ tenant: { id: 1 } }));
    expect(key({ tenant: 'id-1' })).not.toEqual(key({ tenant: { id: 1 } }));
    expect(key({ tenant: [1] })).not.toEqual(key({ tenant: { id: 1 } }));
  });

  it('keys a value read in an object by that value', () => {
    const paths = read({ securityContext: { tenant: { id: 1 } } }, symbols => (symbols.securityContext.tenant as { id: number }).id);
    const key = (securityContext: unknown) => ContextReads.valuesKey({ securityContext }, paths);

    expect(key({ tenant: { id: 1, name: 'a' } })).toEqual(key({ tenant: { id: 1 } }));
    expect(key({ tenant: { id: 2 } })).not.toEqual(key({ tenant: { id: 1 } }));
  });

  it('keys an inherited method by the type of its object', () => {
    const paths = read({ securityContext: { groups: ['a'] } }, symbols => (symbols.securityContext.groups as string[]).filter(g => g));
    const key = (securityContext: unknown) => ContextReads.valuesKey({ securityContext }, paths);

    expect(key({ groups: ['a'] })).toBeDefined();
    expect(key({ groups: ['b'] })).not.toEqual(key({ groups: ['a'] }));
    expect(key({ groups: { filter: 'own' } })).not.toEqual(key({ groups: ['a'] }));
  });

  it('keys a check for a property an object lacks by whether it has it', () => {
    const paths = read(
      { securityContext: { tenant: { id: 1 } } },
      symbols => Object.getOwnPropertyDescriptor(symbols.securityContext.tenant, 'filter')
    );
    const key = (securityContext: unknown) => ContextReads.valuesKey({ securityContext }, paths);

    expect(key({ tenant: { id: 2 } })).toEqual(key({ tenant: { id: 1 } }));
    expect(key({ tenant: { filter: 'x' } })).not.toEqual(key({ tenant: { id: 1 } }));
  });

  it('can\'t key a value JSON doesn\'t tell apart', () => {
    const paths = read({ securityContext: { regions: new Map() } }, symbols => symbols.securityContext.regions);

    expect(ContextReads.valuesKey({ securityContext: { regions: new Map([['main', 'eu']]) } }, paths)).toBeUndefined();
  });
});
