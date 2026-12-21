import spawn from 'cross-spawn';
import type { ChildProcess, SpawnOptions } from 'child_process';
import { Readable } from 'stream';
import shell from 'shelljs';

export function getRealType(value: any): string {
  if (value === null) {
    return 'null';
  }

  return typeof value;
}

function waitForExit(child: ChildProcess, description: string): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    child.on('error', reject);
    child.on('close', (code) => {
      if (code !== 0) {
        reject(
          new Error(
            `${description} failed with exit code ${code}. Please check your console.`
          )
        );
        return;
      }
      resolve();
    });
  });
}

/**
 * Runs `command` without a shell: every item of `args` reaches the program as a single argument, verbatim.
 *
 * With `options.shell` the shell interprets `command` as is, so it must be a trusted string;
 * `args` are rejected there, because the shell would interpret them too.
 */
export async function executeCommand(
  command: string,
  args: string[] = [],
  options: SpawnOptions = {}
) {
  const { shell: useShell, ...restOptions } = options;

  if (useShell) {
    if (args.length) {
      throw new Error('Arguments can not be used together with the shell option, make them a part of the command');
    }

    return waitForExit(
      spawn(command, [], { stdio: 'inherit', ...restOptions, shell: useShell }),
      command
    );
  }

  return waitForExit(
    spawn(command, args, { stdio: 'inherit', ...restOptions, shell: false }),
    [command, ...args].join(' ')
  );
}

// Executes `command` in `dir`, returns the error code. Preserves working directory.
export function execInDir(dir: string, command: string): number {
  const crtDir = process.cwd();

  try {
    process.chdir(dir);
    const result = shell.exec(command);
    return result.code;
  } finally {
    process.chdir(crtDir);
  }
}

export function assertNonNullable<T>(name: string, x: T): asserts x is NonNullable<T> {
  if (x === undefined || x === null) {
    throw new Error(`${name} is not defined.`);
  }
}

// If x is nullable, throws and error, else return x with a nonnulable type.
export function checkNonNullable<T>(name: string, x: T): NonNullable<T> {
  assertNonNullable(name, x);
  return x;
}

export async function streamToArray<T>(stream: Readable): Promise<T[]> {
  const result: T[] = [];

  for await (const x of stream) {
    result.push(x);
  }
  return result;
}

// https://nodejs.org/api/stream.html#readablewrapstream
// https://nodejs.org/api/stream.html#compatibility-with-older-nodejs-versions
export async function oldStreamToArray<T>(stream: NodeJS.ReadableStream): Promise<T[]> {
  return streamToArray(new Readable().wrap(stream));
}

export function notEmpty<T>(value: T | null | undefined): value is T {
  return value !== null && value !== undefined;
}
