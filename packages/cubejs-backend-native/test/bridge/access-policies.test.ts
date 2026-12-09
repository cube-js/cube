import { newModelContext, NativeAccessPolicy } from '../../js';
import { bridgeHarnessAvailable, compileAccessPolicies } from './helpers';

const describeBridge = bridgeHarnessAvailable ? describe : describe.skip;

// The policies are handed over when the model context is created and their
// functions run in later calls, each with that call's security context.
describeBridge('bridge: access policies held by the model context', () => {
  const regionPolicy: NativeAccessPolicy = {
    cubeName: 'orders',
    group: 'manager',
    conditions: [(securityContext: any) => securityContext.active === true],
    rowLevel: {
      filters: [{
        memberReference: 'orders.region',
        operator: 'equals',
        values: (securityContext: any) => [securityContext.region],
      }],
    },
  };

  it('evaluates the functions against the security context of each later call', () => {
    const modelContext = newModelContext({ accessPolicies: [regionPolicy] });

    for (const region of ['EU', 'US']) {
      expect(compileAccessPolicies(modelContext, ['orders'], { active: true, region }, ['manager'])).toEqual({
        orders: [{
          rowFilters: [{ member: 'orders.region', operator: 'equals', values: [region] }],
        }],
      });
    }
  });

  it('leaves out policies whose groups or conditions rule them out', () => {
    const modelContext = newModelContext({ accessPolicies: [regionPolicy] });

    expect(compileAccessPolicies(modelContext, ['orders'], { active: true }, ['analyst'])).toEqual({ orders: [] });
    expect(compileAccessPolicies(modelContext, ['orders'], { active: false }, ['manager'])).toEqual({ orders: [] });
  });

  it('reports a cube without policies as null', () => {
    const modelContext = newModelContext({ accessPolicies: [regionPolicy] });

    expect(compileAccessPolicies(modelContext, ['users'], {}, [])).toEqual({ users: null });
  });

  it('keeps nested filters, a single value and filters without values', () => {
    const modelContext = newModelContext({
      accessPolicies: [{
        cubeName: 'orders',
        rowLevel: {
          filters: [{
            or: [
              { memberReference: 'orders.amount', operator: 'gt', values: () => 100 },
              { and: [{ memberReference: 'orders.status', operator: 'set' }] },
            ],
          }],
        },
      }],
    });

    expect(compileAccessPolicies(modelContext, ['orders'], {}, [])).toEqual({
      orders: [{
        rowFilters: [{
          or: [
            { member: 'orders.amount', operator: 'gt', values: [100] },
            { and: [{ member: 'orders.status', operator: 'set', values: null }] },
          ],
        }],
      }],
    });
  });

  it('grants every row with allowAll or without rowLevel', () => {
    const modelContext = newModelContext({
      accessPolicies: [
        { cubeName: 'orders', rowLevel: { allowAll: true } },
        { cubeName: 'orders', memberLevel: { includesMembers: ['orders.status'], excludesMembers: [] } },
      ],
    });

    expect(compileAccessPolicies(modelContext, ['orders'], {}, [])).toEqual({ orders: [{}, {}] });
  });

  it('rejects a condition that does not return a boolean', () => {
    const modelContext = newModelContext({
      accessPolicies: [{ cubeName: 'orders', conditions: [() => 'yes'] }],
    });

    expect(() => compileAccessPolicies(modelContext, ['orders'], {}, [])).toThrow(/must return boolean/);
  });

  it('propagates an error thrown by a filter function', () => {
    const modelContext = newModelContext({
      accessPolicies: [{
        cubeName: 'orders',
        rowLevel: {
          filters: [{
            memberReference: 'orders.region',
            operator: 'equals',
            values: () => {
              throw new Error('no region');
            },
          }],
        },
      }],
    });

    expect(() => compileAccessPolicies(modelContext, ['orders'], {}, [])).toThrow(/no region/);
  });

  it('fails the queries on a cube whose policy has both group and groups', () => {
    const modelContext = newModelContext({
      accessPolicies: [{ cubeName: 'orders', group: 'manager', groups: ['analyst'] }],
    });

    expect(() => compileAccessPolicies(modelContext, ['orders'], {}, [])).toThrow(/cannot have both 'group' and 'groups'/);
    expect(compileAccessPolicies(modelContext, ['users'], {}, [])).toEqual({ users: null });
  });

  it('rejects a filter without a member or nesting when the model context is created', () => {
    expect(() => newModelContext({
      accessPolicies: [{ cubeName: 'orders', rowLevel: { filters: [{ operator: 'equals' }] } }],
    })).toThrow(/needs a member and an operator/);
  });
});
