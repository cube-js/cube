/**
 * Records which context values a rendering reads, so what it rendered can be reused for every
 * context with the same values there. A read of a whole object, such as listing its keys, records
 * the object, so it is compared whole.
 */
export type ContextPath = string[];

/**
 * `type`: only whether the value is an object, an array or neither was read, as by passing it on.
 * `own`: a property that may come from the prototype, such as an array's `filter`: an inherited
 * one is the same for every value of its object's type.
 */
export type ContextRead = { path: ContextPath, kind?: 'type' | 'own' };

export class ContextReads {
  protected readonly paths = new Map<string, ContextRead>();

  protected readonly proxies = new Map<string, object>();

  // `toJSON` of the recorded root: unique, so caches keyed by context don't share entries across recordings
  protected readonly marker: string;

  public constructor(protected readonly contextSymbols: Record<string, unknown>) {
    this.marker = `context-reads-${ContextReads.recordings++}`;
  }

  protected static recordings = 0;

  /**
   * Context symbols that record what is read from them. The top-level keys aren't recorded: they
   * are part of the key the rendering is kept by.
   */
  public recordingContextSymbols(): Record<string, unknown> {
    return this.wrap(this.contextSymbols, [], true) as Record<string, unknown>;
  }

  public readPaths(): ContextRead[] {
    return [...this.paths.values()].sort((a, b) => (JSON.stringify(a) < JSON.stringify(b) ? -1 : 1));
  }

  public static topLevelKeys(contextSymbols: Record<string, unknown> | undefined): string[] {
    return Object.keys(contextSymbols || {}).sort();
  }

  /**
   * The values `contextSymbols` has at `paths`, as a key. `undefined` is kept apart from `null`.
   * None when a value doesn't serialise to JSON one to one, such as a `Map`: it can't be keyed.
   */
  public static valuesKey(contextSymbols: Record<string, unknown> | undefined, paths: ContextRead[]): string | undefined {
    const values = paths.map(({ path, kind }) => {
      if (kind === 'own') {
        const parent = ContextReads.valueAt(contextSymbols, path.slice(0, -1));
        if (parent !== null && typeof parent === 'object' && !Object.prototype.hasOwnProperty.call(parent, path[path.length - 1])) {
          return `inherited:${ContextReads.typeOf(parent)}`;
        }
      }
      const value = ContextReads.valueAt(contextSymbols, path);
      return kind === 'type' && value !== undefined ? ContextReads.typeOf(value) : value;
    });
    if (!values.every(value => value === undefined || ContextReads.isJsonFaithful(value))) {
      return undefined;
    }
    return JSON.stringify(values.map(value => (value === undefined ? [] : [value])));
  }

  protected static typeOf(value: unknown): string {
    if (Array.isArray(value)) {
      return 'array';
    }
    return ContextReads.isPlain(value) ? 'object' : `other:${value === null ? 'null' : typeof value}`;
  }

  protected static isJsonFaithful(value: unknown): boolean {
    if (value === null || typeof value === 'string' || typeof value === 'boolean') {
      return true;
    }
    if (typeof value === 'number') {
      return Number.isFinite(value);
    }
    if (value instanceof Date) {
      return !Number.isNaN(value.getTime());
    }
    return ContextReads.isPlain(value) && Object.keys(value).every(
      key => ContextReads.isJsonFaithful((value as Record<string, unknown>)[key])
    );
  }

  protected static valueAt(root: unknown, path: ContextPath): unknown {
    let value: unknown = root;

    for (const key of path) {
      if (value === null || typeof value !== 'object') {
        return undefined;
      }
      value = (value as Record<string, unknown>)[key];
    }
    return value;
  }

  // Other objects, such as a `Date` or a `Map`, keep internal slots a proxy can't reach: they are read whole
  protected static isPlain(value: unknown): value is object {
    if (value === null || typeof value !== 'object') {
      return false;
    }
    const proto = Object.getPrototypeOf(value);
    return Array.isArray(value) || proto === Object.prototype || proto === null;
  }

  protected record(path: ContextPath, kind?: ContextRead['kind']) {
    const read: ContextRead = kind ? { path, kind } : { path };
    this.paths.set(JSON.stringify(read), read);
  }

  protected wrap(target: object, path: ContextPath, root = false): object {
    const id = JSON.stringify(path);
    const existing = this.proxies.get(id);
    if (existing) {
      return existing;
    }
    const proxy = new Proxy(target, {
      get: (obj, prop, receiver) => {
        if (prop === 'toJSON') {
          if (root) {
            return () => this.marker;
          }
          // Serialising a nested object reads all of it
          this.record(path);
          return Reflect.get(obj, prop, receiver);
        }
        const value = Reflect.get(obj, prop, receiver);
        if (typeof prop === 'symbol') {
          return value;
        }
        const propPath = [...path, prop];
        const descriptor = Object.getOwnPropertyDescriptor(obj, prop);
        if (ContextReads.isPlain(value) && !(descriptor && !descriptor.configurable && !descriptor.writable)) {
          // A render can branch on it being there without reading into it
          this.record(propPath, 'type');
          return this.wrap(value, propPath);
        }
        this.record(propPath, descriptor ? undefined : 'own');
        return value;
      },
      has: (obj, prop) => {
        if (!root) {
          this.record(path);
        }
        return Reflect.has(obj, prop);
      },
      ownKeys: (obj) => {
        if (!root) {
          this.record(path);
        }
        return Reflect.ownKeys(obj);
      },
      // A proxy over this one asks for a descriptor to check what it returns: a read of that property
      getOwnPropertyDescriptor: (obj, prop) => {
        if (!root && typeof prop !== 'symbol') {
          this.record([...path, prop], Object.prototype.hasOwnProperty.call(obj, prop) ? undefined : 'own');
        }
        return Reflect.getOwnPropertyDescriptor(obj, prop);
      },
    });
    this.proxies.set(id, proxy);
    return proxy;
  }
}
