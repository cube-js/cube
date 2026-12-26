import { Readable } from 'stream';
import {
  getRealType,
  assertNonNullable,
  checkNonNullable,
  streamToArray,
  oldStreamToArray,
  executeCommand,
} from '../src';

test('getRealType', () => {
  expect(getRealType(1)).toBe('number');
  expect(getRealType({})).toBe('object');
  expect(getRealType(null)).toBe('null');
});

test('assertNonNullable', () => {
  expect(() => assertNonNullable('abc', undefined)).toThrow('abc is not defined.');
});

test('checkNonNullable', () => {
  expect(checkNonNullable('abc', 123)).toEqual(123);
  expect(() => checkNonNullable('abc', undefined)).toThrow('abc is not defined.');
});

test('streamToArray', async () => {
  const stream = Readable.from([0, 1, 2, 3, 4]);
  expect(await streamToArray(stream)).toEqual([0, 1, 2, 3, 4]);
});

test('oldStreamToArray', async () => {
  // TODO(cristipp) Not sure how to import or create NodeJS.ReadableStream
});

describe('executeCommand', () => {
  const exitWithArgLength = 'process.exit(process.argv.length === 2 && process.argv[1] === "a b; exit 0 #" ? 0 : 7)';

  test('passes arguments verbatim', async () => {
    await executeCommand(process.execPath, ['-e', exitWithArgLength, 'a b; exit 0 #'], { stdio: 'ignore' });
  });

  test('rejects on a non-zero exit code', async () => {
    await expect(
      executeCommand(process.execPath, ['-e', 'process.exit(3)'], { stdio: 'ignore' })
    ).rejects.toThrow('failed with exit code 3');
  });

  test('runs the command through a shell with the shell option', async () => {
    await executeCommand('exit 0', [], { stdio: 'ignore', shell: true });
    await expect(
      executeCommand('exit 4', [], { stdio: 'ignore', shell: true })
    ).rejects.toThrow('failed with exit code 4');
  });

  test('runs the command through the shell named in the shell option', async () => {
    // eslint-disable-next-line no-template-curly-in-string
    await executeCommand('test -n "${BASH_VERSION}"', [], { stdio: 'ignore', shell: '/bin/bash' });
  });

  test('rejects arguments with the shell option', async () => {
    await expect(
      executeCommand('echo', ['a'], { stdio: 'ignore', shell: true })
    ).rejects.toThrow('Arguments can not be used together with the shell option');
  });

  test('rejects when the command is not found', async () => {
    await expect(executeCommand('exit 0', [], { stdio: 'ignore' })).rejects.toThrow('ENOENT');
  });
});
