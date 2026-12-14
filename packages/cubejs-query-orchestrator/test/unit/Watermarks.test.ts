import { watermarkParam } from '@cubejs-backend/shared';

import {
  PreAggregationDescription,
  replaceWatermarkParams,
  replaceWatermarksInDescription,
  watermarkValueFromResult,
} from '../../src';

describe('Watermarks', () => {
  const param = watermarkParam('orders.etl');

  test('reads the first column of the first row', () => {
    expect(watermarkValueFromResult([{ max: '2026-12-01 10:00:00' }, { max: 'ignored' }])).toEqual('2026-12-01 10:00:00');
    expect(watermarkValueFromResult([{ max: 42 }])).toEqual('42');
    // As a snapshot records it
    expect(watermarkValueFromResult([{ max: new Date('2026-12-01T10:00:00.000Z') }])).toEqual('2026-12-01T10:00:00.000Z');
    expect(watermarkValueFromResult([{ max: null }])).toBeNull();
    expect(watermarkValueFromResult([])).toBeNull();
  });

  test('replaces the params of its groups only', () => {
    expect(replaceWatermarkParams(['a', param], { 'orders.etl': 'w1' })).toEqual(['a', 'w1']);
    expect(() => replaceWatermarkParams([watermarkParam('returns.etl')], { 'orders.etl': 'w1' }))
      .toThrow("No watermark of refresh group 'returns.etl' to render WATERMARKS with");
    const params = ['a'];
    expect(replaceWatermarkParams(params, {})).toBe(params);
  });

  test('keeps the structure version of the SQL as written', () => {
    const loadSql: [string, string[]] = ['CREATE TABLE t AS SELECT * FROM orders WHERE loaded_at <= $1', [param]];
    const description = <PreAggregationDescription><unknown>{
      loadSql,
      invalidateKeyQueries: [['SELECT max(updated_at) FROM orders WHERE loaded_at <= $1', [param], { renewalThreshold: 10 }]],
      preAggregationStartEndQueries: [['SELECT min(t) FROM orders WHERE loaded_at <= $1', [param]], ['SELECT 1', []]],
      indexesSql: [{ indexName: 'i', sql: ['CREATE INDEX i ON t (a)', []] }],
    };

    const replaced = replaceWatermarksInDescription(description, { 'orders.etl': 'w1' });

    expect(replaced.structureVersionLoadSql).toBe(loadSql);
    expect(replaced.loadSql[1]).toEqual(['w1']);
    expect(replaced.invalidateKeyQueries[0]).toEqual(['SELECT max(updated_at) FROM orders WHERE loaded_at <= $1', ['w1'], { renewalThreshold: 10 }]);
    expect(replaced.preAggregationStartEndQueries[0][1]).toEqual(['w1']);
    expect(replaced.indexesSql).toEqual(description.indexesSql);
  });

  // An unclipped partition then reuses its SQL tuple for the structure version and the load
  test('keeps no separate structure version when only a refresh key reads the watermark', () => {
    const description = <PreAggregationDescription><unknown>{
      loadSql: ['CREATE TABLE t AS SELECT * FROM orders', []],
      invalidateKeyQueries: [['SELECT max(updated_at) FROM orders WHERE loaded_at <= $1', [param], { renewalThreshold: 10 }]],
    };

    const replaced = replaceWatermarksInDescription(description, { 'orders.etl': 'w1' });

    expect(replaced.structureVersionLoadSql).toBeUndefined();
    expect(replaced.loadSql).toBe(description.loadSql);
    expect(replaced.invalidateKeyQueries[0][1]).toEqual(['w1']);
  });
});
