# Sourced by the scripts of databases that are tested in several versions.

# run_versions <count> <function> <version>...
# Calls the function for each version, up to <count> of them at once, and fails if any of them failed.
# All versions run, also when one fails. The output of each is printed in one piece, in the order of the versions.
run_versions() {
  local count="$1" run="$2" status=0 stopped=0 logs version
  shift 2
  logs="$(mktemp -d)"
  # When CI stops a step that takes too long, start no more versions and print what the others wrote
  trap 'stopped=1' TERM

  local -A pids=()
  local last="${!#}"
  for version in "$@"; do
    while (( !stopped && $(jobs -rp | wc -l) >= count )); do
      wait -n || true # the status is collected below
    done
    if (( stopped )); then break; fi
    (
      set -eo pipefail
      # Nx keeps a database there, which runs at the same time shouldn't share
      export NX_WORKSPACE_DATA_DIRECTORY="$logs/nx-$version"
      # The versions write the coverage report to the same directory, so only the last one writes it
      if [[ "$version" != "$last" ]]; then export CUBE_TEST_COVERAGE=false; fi
      "$run" "$version"
    ) > "$logs/$version.log" 2>&1 &
    pids[$version]=$!
  done

  for version in "$@"; do
    local result=0
    if [[ -z "${pids[$version]:-}" ]]; then continue; fi
    wait "${pids[$version]}" || result=$?
    echo "::group::$version"
    cat "$logs/$version.log"
    echo "::endgroup::"
    if (( result != 0 )); then
      echo "::error::The tests of version $version failed with exit code $result"
      status=1
    fi
  done

  trap - TERM
  if (( stopped )); then status=1; fi
  rm -rf "$logs"
  return "$status"
}
