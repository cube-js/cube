#!/bin/bash
# Serves a folder as a registry on localhost:5000, which push.yml uses to pass the :dev image between jobs.
# Usage: local-registry.sh <folder>
set -euo pipefail

# registry:2. Pinned because docker-dev-attest pushes and attests what this registry serves.
IMAGE=registry@sha256:a3d8aaa63ed8681a604f1dea0aa03f100d5895b6a58ace528858a7b332415373

for _ in 1 2 3 4 5; do
  docker pull "$IMAGE" && break
  sleep 5
done
docker run -d -p 5000:5000 -v "$1:/var/lib/registry" "$IMAGE"
