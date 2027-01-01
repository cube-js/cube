import { TCubeDimension } from '@cubejs-client/core';

import { TCubeFolder } from '../QueryBuilderV2/types';
import {
  compareMemberSearchNames,
  getMemberSearchName,
} from '../QueryBuilderV2/utils/get-member-search-name';

const folder = (name: string): TCubeFolder => ({ name, members: [] });
const dimension = (name: string, shortTitle: string) =>
  ({ name, shortTitle, title: shortTitle, type: 'string' }) as TCubeDimension;

describe('getMemberSearchName', () => {
  it('drops the cube name from members', () => {
    expect(
      getMemberSearchName(dimension('orders.status', 'Order status'), 'name')
    ).toBe('status');
    expect(
      getMemberSearchName(dimension('orders.status', 'Order status'), 'title')
    ).toBe('Order status');
  });

  it('keeps folder names whole, dots included', () => {
    expect(getMemberSearchName(folder('3. Dimensions'), 'name')).toBe(
      '3. Dimensions'
    );
    expect(getMemberSearchName(folder('3. Dimensions'), 'title')).toBe(
      '3. Dimensions'
    );
    expect(getMemberSearchName(folder('Metrics'), 'name')).toBe('Metrics');
  });
});

describe('compareMemberSearchNames', () => {
  const sortFolders = (names: string[]) =>
    names
      .map(folder)
      .sort((a, b) => compareMemberSearchNames(a, b, 'name'))
      .map((f) => f.name);

  it('sorts numbered folders by their number', () => {
    expect(sortFolders(['2. A', '1. B'])).toEqual(['1. B', '2. A']);
    expect(sortFolders(['3. Pages', '1. Metrics', '2. Events'])).toEqual([
      '1. Metrics',
      '2. Events',
      '3. Pages',
    ]);
    expect(sortFolders(['10. Ten', '2. Two', '1. One'])).toEqual([
      '1. One',
      '2. Two',
      '10. Ten',
    ]);
  });

  it('still sorts members by the name after the cube', () => {
    const members = [
      dimension('a_cube.zeta', 'Zeta'),
      dimension('z_cube.alpha', 'Alpha'),
    ];
    expect(
      members
        .sort((a, b) => compareMemberSearchNames(a, b, 'name'))
        .map((m) => m.name)
    ).toEqual(['z_cube.alpha', 'a_cube.zeta']);
  });
});
