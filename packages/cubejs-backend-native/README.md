<p align="center"><a href="https://cube.dev"><img src="https://i.imgur.com/zYHXm4o.png" alt="Cube" width="300px"></a></p>

[Website](https://cube.dev) • [Docs](https://docs.cube.dev) • [Blog](https://cube.dev/blog) • [Slack](https://slack.cube.dev) • [Twitter](https://twitter.com/the_cube_dev)

[![npm version](https://badge.fury.io/js/%40cubejs-backend%2Fserver.svg)](https://badge.fury.io/js/%40cubejs-backend%2Fserver)
[![GitHub Actions](https://github.com/cube-js/cube.js/workflows/Build/badge.svg)](https://github.com/cube-js/cube.js/actions?query=workflow%3ABuild+branch%3Amaster)

# Cube Native

Native module for Cube (binding to Rust codebase).

The native module is required: Cube does not run without it, whichever SQL
planner is enabled. Every platform Cube supports has at least the fallback
build; Cube does not run on platforms with no build at all (e.g. `linux-musl`).

## Supported architectures and platforms

> If your platform/architecture is not supported, you can launch Cube
> using Docker.

[Learn more](https://github.com/cube-js/cube.js#getting-started)

There are two different types of builds: with Python, and a fallback.
If Cube cannot detect a `libpython` library or your system is not supported, it will use a fallback build.

### With python

Supported python versions: `3.12`, `3.11`, `3.10`, `3.9`.

|          | `linux-gnu` | `linux-musl` | `darwin` | `win32` |
|----------|:-----------:|:------------:|:--------:|:-------:|
| `x86`    |     N/A     |     N/A      |   N/A    |   N/A   |
| `x86_64` |      ✅      |     N/A      |   N/A    |   N/A   |
| `arm64`  |      ✅      |     N/A      |   N/A    |   N/A   |

### Fallback (without python)

|          | `linux-gnu` | `linux-musl` | `darwin` | `win32` |
|----------|:-----------:|:------------:|:--------:|:-------:|
| `x86`    |     N/A     |     N/A      |   N/A    |   N/A   |
| `x86_64` |      ✅      |     N/A      |   N/A    |    ✅    |
| `arm64`  |      ✅      |     N/A      |    ✅     |         |

`darwin-x86_64` (Intel Macs) is no longer supported: GitHub deprecated its Intel macOS runners and Apple
has dropped Intel Macs from new macOS releases. Use an Apple Silicon Mac or the Docker image.

### License

Cube Native is [Apache 2.0 licensed](./LICENSE).

