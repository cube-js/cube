import { buildObjectShape } from '@cubejs-backend/shared';

/**
 * Registered globally, so a batch is recognized across the copies of this package that drivers
 * installed from different versions end up with, where `instanceof` fails.
 */
const COLUMNAR_BATCH_BRAND = Symbol.for('@cubejs-backend/base-driver/ColumnarBatch');

export const COLUMNAR_BATCH_FORMAT_VERSION = 1;

/**
 * What a batch becomes in JSON. `columnarBatch` is the marker a reader recognizes it by: a result
 * set is otherwise an array of rows, so an object carrying this key cannot be one.
 */
export type SerializedColumnarBatch = {
  columnarBatch: number,
  members: string[],
  columns: unknown[][],
  rowCount: number,
};

/**
 * A result set stored by column instead of by row.
 *
 * The row form repeats every column name on every row, so its JSON is larger and slower to parse.
 * A batch names the columns once, which is what the cache and the queue store when
 * `CUBEJS_CACHE_AND_QUEUE_COLUMNAR` is on.
 */
export class ColumnarBatch<R extends object = Record<string, unknown>> {
  protected readonly [COLUMNAR_BATCH_BRAND] = true;

  public readonly rowCount: number;

  /**
   * @param members Column names, unique
   * @param columns One array of values per member, all of the same length
   * @param rowCount Only needed for a batch without columns, where no column tells the length
   */
  public constructor(
    public readonly members: string[],
    public readonly columns: unknown[][],
    rowCount?: number,
  ) {
    if (members.length !== columns.length) {
      throw new Error(`ColumnarBatch expects one column per member, got ${members.length} members and ${columns.length} columns`);
    }

    if (rowCount === undefined) {
      this.rowCount = columns.length ? columns[0].length : 0;
    } else {
      this.rowCount = rowCount;
    }

    for (let j = 0; j < columns.length; j++) {
      if (columns[j].length !== this.rowCount) {
        throw new Error(`ColumnarBatch column "${members[j]}" has ${columns[j].length} values, expected ${this.rowCount}`);
      }
    }
  }

  public static isColumnarBatch(value: unknown): value is ColumnarBatch<any> {
    return typeof value === 'object' && value !== null && (value as any)[COLUMNAR_BATCH_BRAND] === true;
  }

  public static isSerialized(value: unknown): value is SerializedColumnarBatch {
    return typeof value === 'object' && value !== null && !Array.isArray(value) &&
      typeof (value as SerializedColumnarBatch).columnarBatch === 'number' &&
      !ColumnarBatch.isColumnarBatch(value);
  }

  /**
   * The members are the keys of the first row: every row is expected to carry the same ones, as
   * rows of one result set do. A key the first row lacks is dropped, and one a later row lacks
   * reads as `undefined`, which JSON stores as `null`.
   */
  public static fromRows<R extends object>(rows: ReadonlyArray<R>): ColumnarBatch<R> {
    const rowCount = rows.length;
    if (rowCount === 0) {
      return new ColumnarBatch<R>([], [], 0);
    }

    const members = Object.keys(rows[0]);
    const columns: unknown[][] = new Array(members.length);

    for (let j = 0; j < members.length; j++) {
      const member = members[j] as keyof R;
      const column = new Array(rowCount);

      for (let i = 0; i < rowCount; i++) {
        column[i] = rows[i][member];
      }

      columns[j] = column;
    }

    return new ColumnarBatch<R>(members, columns, rowCount);
  }

  public static fromJSON<R extends object = Record<string, unknown>>(value: SerializedColumnarBatch): ColumnarBatch<R> {
    if (!ColumnarBatch.isSerialized(value)) {
      throw new Error('Unable to restore ColumnarBatch: the value is not a serialized batch');
    }

    if (value.columnarBatch !== COLUMNAR_BATCH_FORMAT_VERSION) {
      throw new Error(
        `Unsupported ColumnarBatch format version: ${value.columnarBatch}, supported: ${COLUMNAR_BATCH_FORMAT_VERSION}. ` +
        'It was written by a newer version of Cube'
      );
    }

    return new ColumnarBatch<R>(value.members, value.columns, value.rowCount);
  }

  public static deserialize<R extends object = Record<string, unknown>>(data: string | Buffer): ColumnarBatch<R> {
    return ColumnarBatch.fromJSON<R>(JSON.parse(typeof data === 'string' ? data : data.toString('utf8')));
  }

  /**
   * Accepts whatever a driver may answer `query(..., { columnar: true })` with: a batch, or plain
   * rows from a driver which does not know the option.
   */
  public static from<R extends object>(value: ColumnarBatch<R> | SerializedColumnarBatch | ReadonlyArray<R>): ColumnarBatch<R> {
    if (ColumnarBatch.isColumnarBatch(value)) {
      return value;
    }

    if (Array.isArray(value)) {
      return ColumnarBatch.fromRows<R>(value);
    }

    return ColumnarBatch.fromJSON<R>(value as SerializedColumnarBatch);
  }

  public toRows(): R[] {
    const { members, columns, rowCount } = this;
    const rows: R[] = new Array(rowCount);
    const objectShape = buildObjectShape(members);

    for (let i = 0; i < rowCount; i++) {
      const row: Record<string, unknown> = objectShape === null ? {} : { ...objectShape };

      for (let j = 0; j < members.length; j++) {
        row[members[j]] = columns[j][i];
      }

      rows[i] = row as R;
    }

    return rows;
  }

  /**
   * Called by `JSON.stringify`, so a batch nested anywhere in a cache entry or a queue result is
   * stored in its columnar form without the writer knowing about it.
   */
  public toJSON(): SerializedColumnarBatch {
    return {
      columnarBatch: COLUMNAR_BATCH_FORMAT_VERSION,
      members: this.members,
      columns: this.columns,
      rowCount: this.rowCount,
    };
  }

  public serialize(): string {
    return JSON.stringify(this);
  }
}

/**
 * For a reader of the cache or the queue: turns a batch, live or as it came out of `JSON.parse`,
 * back into the rows the rest of the code works with. Anything else is returned as is.
 */
export function rowsFromColumnar<T>(value: T): T {
  if (ColumnarBatch.isColumnarBatch(value)) {
    return value.toRows() as unknown as T;
  }

  if (ColumnarBatch.isSerialized(value)) {
    return ColumnarBatch.fromJSON(value).toRows() as unknown as T;
  }

  return value;
}
