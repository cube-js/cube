import { UserError } from './UserError';

/**
 * `WATERMARKS`: `WATERMARKS.<group>` renders as the watermark of one of the cube's refresh groups,
 * named alone or, as `WATERMARKS.<cube>.<group>`, by its path.
 */
export function watermarksProxy(render: (group: string) => string, path?: string): object {
  return new Proxy({}, {
    get(_target, prop) {
      if (prop === '_objectWithResolvedProperties') {
        return true;
      }
      if (prop === Symbol.toPrimitive || prop === 'toString' || prop === 'valueOf') {
        return () => {
          if (!path) {
            throw new UserError('WATERMARKS needs a group: WATERMARKS.<group> or WATERMARKS.<cube>.<group>');
          }
          return render(path);
        };
      }
      // Inert to serialization and promise checks
      if (typeof prop !== 'string' || prop === 'toJSON' || prop === 'then') {
        return undefined;
      }
      return watermarksProxy(render, path ? `${path}.${prop}` : prop);
    },
  });
}
