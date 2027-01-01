import {
  TCubeDimension,
  TCubeMeasure,
  TCubeSegment,
} from '@cubejs-client/core';

import { Cube, MemberViewType, TCubeFolder, TCubeHierarchy } from '../types';

type SearchableMember =
  | TCubeMeasure
  | TCubeDimension
  | TCubeSegment
  | TCubeFolder
  | TCubeHierarchy
  | Cube;

export function getMemberSearchName(
  member: SearchableMember,
  memberViewType: MemberViewType
) {
  // Member names are `cube.member`, but folder names are plain strings that can
  // contain dots themselves (`1. Metrics`), so they are used as they are.
  const isFolder = 'members' in member;
  const name = isFolder
    ? member.name
    : (member.name.split('.')[1] ?? member.name);

  if (memberViewType === 'name') {
    return name;
  }

  if ('shortTitle' in member) {
    return member.shortTitle ?? name;
  }

  if ('title' in member) {
    return member.title ?? name;
  }

  return name;
}

/**
 * Sorts members and folders by their search name. Numbers inside names are
 * compared by value, so `2. Events` comes before `10. Pages`.
 */
export function compareMemberSearchNames(
  a: SearchableMember,
  b: SearchableMember,
  memberViewType: MemberViewType
) {
  return getMemberSearchName(a, memberViewType).localeCompare(
    getMemberSearchName(b, memberViewType),
    undefined,
    { numeric: true }
  );
}
