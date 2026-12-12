import { ColumnarBatch, rowsFromColumnar } from '../../src';

describe('ColumnarBatch', () => {
  const rows = [
    { id: 1, name: 'a', amount: '10.5', flag: true },
    { id: 2, name: null, amount: '0', flag: false },
    { id: 3, name: 'c', amount: null, flag: null },
  ];

  test('fromRows pivots rows into columns', () => {
    const batch = ColumnarBatch.fromRows(rows);

    expect(batch.members).toEqual(['id', 'name', 'amount', 'flag']);
    expect(batch.columns).toEqual([
      [1, 2, 3],
      ['a', null, 'c'],
      ['10.5', '0', null],
      [true, false, null],
    ]);
    expect(batch.rowCount).toBe(3);
  });

  test('toRows restores the rows', () => {
    expect(ColumnarBatch.fromRows(rows).toRows()).toEqual(rows);
  });

  test('serialize names every member once and deserialize restores the rows', () => {
    const serialized = ColumnarBatch.fromRows(rows).serialize();

    expect(JSON.parse(serialized)).toEqual({
      columnarBatch: 1,
      members: ['id', 'name', 'amount', 'flag'],
      columns: [
        [1, 2, 3],
        ['a', null, 'c'],
        ['10.5', '0', null],
        [true, false, null],
      ],
      rowCount: 3,
    });
    expect(ColumnarBatch.deserialize(serialized).toRows()).toEqual(rows);
    expect(ColumnarBatch.deserialize(Buffer.from(serialized)).toRows()).toEqual(rows);
  });

  test('is serialized by JSON.stringify wherever it is nested', () => {
    const entry = JSON.parse(JSON.stringify({ time: 1, result: ColumnarBatch.fromRows(rows) }));

    expect(ColumnarBatch.isSerialized(entry.result)).toBe(true);
    expect(ColumnarBatch.fromJSON(entry.result).toRows()).toEqual(rows);
  });

  test('empty result', () => {
    const batch = ColumnarBatch.fromRows([]);

    expect(batch.rowCount).toBe(0);
    expect(batch.toRows()).toEqual([]);
    expect(ColumnarBatch.deserialize(batch.serialize()).toRows()).toEqual([]);
  });

  test('rows without columns keep their count', () => {
    const batch = ColumnarBatch.deserialize(ColumnarBatch.fromRows([{}, {}]).serialize());

    expect(batch.rowCount).toBe(2);
    expect(batch.toRows()).toEqual([{}, {}]);
  });

  test('a value a later row lacks is stored as null', () => {
    const batch = ColumnarBatch.fromRows<Record<string, unknown>>([{ a: 1, b: 2 }, { a: 3 }]);

    expect(ColumnarBatch.deserialize(batch.serialize()).toRows()).toEqual([{ a: 1, b: 2 }, { a: 3, b: null }]);
  });

  test('wide result, past the fast-properties object shape', () => {
    const wide: Record<string, number> = {};

    for (let i = 0; i < 200; i++) {
      wide[`column_${i}`] = i;
    }

    expect(ColumnarBatch.fromRows([wide, wide]).toRows()).toEqual([wide, wide]);
  });

  test('a __proto__ column stays a cell', () => {
    const batch = new ColumnarBatch(['__proto__', 'id'], [['x'], [1]]);
    const [row] = batch.toRows();

    expect(Object.keys(row)).toEqual(['__proto__', 'id']);
    expect(Object.getPrototypeOf(row)).toBe(Object.prototype);
  });

  test('from accepts a batch, a serialized batch and rows', () => {
    const batch = ColumnarBatch.fromRows(rows);

    expect(ColumnarBatch.from(batch)).toBe(batch);
    expect(ColumnarBatch.from(batch.toJSON()).toRows()).toEqual(rows);
    expect(ColumnarBatch.from(rows).toRows()).toEqual(rows);
  });

  test('isColumnarBatch and isSerialized tell the forms apart', () => {
    const batch = ColumnarBatch.fromRows(rows);

    expect(ColumnarBatch.isColumnarBatch(batch)).toBe(true);
    expect(ColumnarBatch.isSerialized(batch)).toBe(false);
    expect(ColumnarBatch.isColumnarBatch(batch.toJSON())).toBe(false);
    expect(ColumnarBatch.isSerialized(batch.toJSON())).toBe(true);

    for (const value of [rows, [], null, undefined, 'str', 1, { types: [], csvRows: '', rowCount: 0 }]) {
      expect(ColumnarBatch.isColumnarBatch(value)).toBe(false);
      expect(ColumnarBatch.isSerialized(value)).toBe(false);
    }
  });

  test('rowsFromColumnar converts both forms and passes anything else through', () => {
    const batch = ColumnarBatch.fromRows(rows);
    const csv = { types: [], csvRows: 'a,b', rowCount: 1 };

    expect(rowsFromColumnar(batch)).toEqual(rows);
    expect(rowsFromColumnar(JSON.parse(batch.serialize()))).toEqual(rows);
    expect(rowsFromColumnar(rows)).toBe(rows);
    expect(rowsFromColumnar(csv)).toBe(csv);
    expect(rowsFromColumnar(null)).toBe(null);
  });

  test('rejects columns of different length', () => {
    expect(() => new ColumnarBatch(['a', 'b'], [[1, 2], [1]])).toThrow('column "b" has 1 values, expected 2');
    expect(() => new ColumnarBatch(['a'], [])).toThrow('one column per member');
  });

  test('rejects a format version it does not know', () => {
    expect(() => ColumnarBatch.fromJSON({ columnarBatch: 2, members: [], columns: [], rowCount: 0 }))
      .toThrow('Unsupported ColumnarBatch format version: 2');
  });
});
