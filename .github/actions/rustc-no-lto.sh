#!/bin/sh
# RUSTC_WORKSPACE_WRAPPER for builds of Cube Store that are not released. By default, rustc runs ThinLTO between the
# codegen units of a crate. The lto setting of a profile would turn that off for the dependencies too, and compile them again.
# -Zthreads is the parallel frontend, as in rustc-parallel-frontend.sh.
exec "$@" -Clto=off -Zthreads=4
