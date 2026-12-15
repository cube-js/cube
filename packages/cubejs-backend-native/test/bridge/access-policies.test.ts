import { NativeAccessPolicy } from '../../js';
import { bridgeHarnessAvailable, compileAccessPolicies } from './helpers';

const describeBridge = bridgeHarnessAvailable ? describe : describe.skip;

describeBridge('bridge: access policies handed over with a query', () => {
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

  it('evaluates the functions against the security context of the query', () => {
    const policies: NativeAccessPolicy[] = [regionPolicy];

    for (const region of ['EU', 'US']) {
      expect(compileAccessPolicies(policies, ['orders'], { active: true, region }, ['manager'])).toEqual({
        orders: [{
          rowFilters: [{ member: 'orders.region', operator: 'equals', values: [region] }],
        }],
      });
    }
  });

  it('leaves out policies whose groups or conditions rule them out', () => {
    const policies: NativeAccessPolicy[] = [regionPolicy];

    expect(compileAccessPolicies(policies, ['orders'], { active: true }, ['analyst'])).toEqual({ orders: [] });
    expect(compileAccessPolicies(policies, ['orders'], { active: false }, ['manager'])).toEqual({ orders: [] });
  });

  it('reports a cube without policies as null', () => {
    const policies: NativeAccessPolicy[] = [regionPolicy];

    expect(compileAccessPolicies(policies, ['users'], {}, [])).toEqual({ users: null });
  });

  it('keeps nested filters, a single value and filters without values', () => {
    const policies: NativeAccessPolicy[] = [{
      cubeName: 'orders',
      rowLevel: {
        filters: [{
          or: [
            { memberReference: 'orders.amount', operator: 'gt', values: () => 100 },
            { and: [{ memberReference: 'orders.status', operator: 'set' }] },
          ],
        }],
      },
    }];

    expect(compileAccessPolicies(policies, ['orders'], {}, [])).toEqual({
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
    const policies: NativeAccessPolicy[] = [
      { cubeName: 'orders', rowLevel: { allowAll: true } },
      { cubeName: 'orders', memberLevel: { includesMembers: ['orders.status'], excludesMembers: [] } },
    ];

    expect(compileAccessPolicies(policies, ['orders'], {}, [])).toEqual({ orders: [{}, {}] });
  });

  it('rejects a condition that does not return a boolean', () => {
    const policies: NativeAccessPolicy[] = [{ cubeName: 'orders', conditions: [() => 'yes'] }];

    expect(() => compileAccessPolicies(policies, ['orders'], {}, [])).toThrow(/must return boolean/);
  });

  it('propagates an error thrown by a filter function', () => {
    const policies: NativeAccessPolicy[] = [{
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
    }];

    expect(() => compileAccessPolicies(policies, ['orders'], {}, [])).toThrow(/no region/);
  });

  it('fails the queries on a cube whose policy has both group and groups', () => {
    const policies: NativeAccessPolicy[] = [{ cubeName: 'orders', group: 'manager', groups: ['analyst'] }];

    expect(() => compileAccessPolicies(policies, ['orders'], {}, [])).toThrow(/cannot have both 'group' and 'groups'/);
    expect(compileAccessPolicies(policies, ['users'], {}, [])).toEqual({ users: null });
  });

  it('rejects a filter without a member or nesting', () => {
    const policies: NativeAccessPolicy[] = [{ cubeName: 'orders', rowLevel: { filters: [{ operator: 'equals' }] } }];

    expect(() => compileAccessPolicies(policies, ['users'], {}, [])).toThrow(/needs a member and an operator/);
  });
});
