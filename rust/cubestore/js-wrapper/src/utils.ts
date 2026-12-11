import process from 'process';
import { execFileSync } from 'child_process';
import { displayCLIWarning, internalExceptions, detectLibc } from '@cubejs-backend/shared';

// x64 Node under Rosetta 2 on Apple Silicon can still run the arm64 binary.
// The key doesn't exist on Intel Macs, so sysctl fails there.
function isAppleSilicon(): boolean {
  try {
    return execFileSync('/usr/sbin/sysctl', ['-n', 'hw.optional.arm64'], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'ignore'],
    }).trim() === '1';
  } catch {
    return false;
  }
}

export function getTarget(): string {
  if (process.arch === 'x64') {
    switch (process.platform) {
      case 'win32':
        return 'x86_64-pc-windows-msvc';
      case 'linux':
        return `x86_64-unknown-linux-${detectLibc()}`;
      case 'darwin':
        if (isAppleSilicon()) {
          return 'aarch64-apple-darwin';
        }

        throw new Error(
          'Cube Store is not supported on macOS with Intel (x86_64) processors',
        );
      default:
        throw new Error(
          `You are using ${process.env} platform on x86 which is not supported by Cube Store`,
        );
    }
  }

  if (process.arch === 'arm64') {
    switch (process.platform) {
      case 'linux':
        switch (detectLibc()) {
          case 'gnu':
            return 'aarch64-unknown-linux-gnu';
          default:
            throw new Error(
              `You are using ${process.env} platform on arm64 with MUSL as standard library which is not supported by Cube Store, please use libc (GNU)`,
            );
        }
      case 'darwin':
        return 'aarch64-apple-darwin';
      default:
        throw new Error(
          `You are using ${process.env} platform on arm64 which is not supported by Cube Store`,
        );
    }
  }

  throw new Error(
    `You are using ${process.arch} architecture on ${process.platform} platform which is not supported by Cube Store`,
  );
}

export function isCubeStoreSupported(): boolean {
  if (process.arch === 'x64') {
    if (process.platform === 'darwin') {
      return isAppleSilicon();
    }

    return ['win32', 'linux'].includes(process.platform);
  }

  if (process.arch === 'arm64') {
    if (process.platform === 'darwin') {
      return true;
    }

    return process.platform === 'linux' && detectLibc() === 'gnu';
  }

  return false;
}
