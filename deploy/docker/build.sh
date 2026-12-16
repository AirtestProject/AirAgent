#!/bin/sh
# Build the unified QA Agent image.
#
# Usage:
#   sh deploy/docker/build.sh
#   QA_AGENT_VERSION=0.1.0 sh deploy/docker/build.sh
#   REGISTRY=registry.example.com QA_AGENT_VERSION=0.1.0 sh deploy/docker/build.sh
#   PLATFORM=linux/amd64 NO_CACHE=1 sh deploy/docker/build.sh
#
# Environment:
#   REGISTRY                       image registry (default: docker.io)
#   IMAGE                          image repository (default: qa-agent); a value
#                                  that already names a registry is used unchanged
#   QA_AGENT_VERSION               image tag (default: latest)
#   PLATFORM                       value passed to docker build --platform
#   NO_CACHE=1                     ignore the Docker build cache
#   FRONTEND_BUILD_CONFIGURATION   Angular configuration (default: production)
#   NODE_MAX_OLD_SPACE_SIZE        Node heap size in MiB (default: 16384)
#
# The image is tagged <REGISTRY>/<IMAGE>:<QA_AGENT_VERSION>, for example
# registry.example.com/qa-agent:0.1.0. Without REGISTRY the tag stays on Docker Hub,
# so the default build is docker.io/qa-agent:latest, the fully qualified form of
# qa-agent:latest.
#
# Extra arguments are forwarded to docker build, for example
#   sh deploy/docker/build.sh --progress=plain
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/../.." && pwd)

registry=${REGISTRY:-docker.io}
image=${IMAGE:-qa-agent}
version=${QA_AGENT_VERSION:-latest}
revision=$(git -C "$repo_root" rev-parse --short HEAD 2>/dev/null || echo unknown)
frontend_configuration=${FRONTEND_BUILD_CONFIGURATION:-production}
node_heap=${NODE_MAX_OLD_SPACE_SIZE:-16384}

# REGISTRY is a registry host, optionally followed by a namespace path. A scheme
# would produce an invalid image reference, so reject it here with a clear message.
case $registry in
    *://*)
        echo "REGISTRY must not include a URL scheme: $registry" >&2
        exit 2
        ;;
esac

# Tolerate trailing slashes, which would otherwise yield "registry.example.com//".
while [ "$registry" != "${registry%/}" ]; do
    registry=${registry%/}
done

if [ -z "$registry" ]; then
    echo "REGISTRY must not be empty; it defaults to docker.io" >&2
    exit 2
fi

# IMAGE may already be registry-qualified, which takes precedence over REGISTRY. As
# in docker references, a first path component with a dot or a port, or "localhost",
# marks a registry.
image_has_registry=0
case $image in
    */*)
        case ${image%%/*} in
            *.*|*:*|localhost) image_has_registry=1 ;;
        esac
        ;;
esac

if [ "$image_has_registry" = 0 ]; then
    image="$registry/$image"
fi

set -- \
    --file "deploy/docker/Dockerfile" \
    --tag "$image:$version" \
    --build-arg "VERSION=$version" \
    --build-arg "VCS_REF=$revision" \
    --build-arg "FRONTEND_BUILD_CONFIGURATION=$frontend_configuration" \
    --build-arg "NODE_MAX_OLD_SPACE_SIZE=$node_heap" \
    "$@"

if [ -n "${PLATFORM:-}" ]; then
    set -- --platform "$PLATFORM" "$@"
fi

if [ "${NO_CACHE:-0}" = 1 ]; then
    set -- --no-cache "$@"
fi

echo "Building $image:$version (revision $revision)"
echo "Context: $repo_root"

# The Dockerfile depends on BuildKit features (cache mounts, --chmod).
export DOCKER_BUILDKIT=1

# Run from the repository root with a relative Dockerfile path so BuildKit
# resolves the context-root .dockerignore consistently.
cd "$repo_root"
exec docker build "$@" .
