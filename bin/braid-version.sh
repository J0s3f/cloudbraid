#!/bin/sh
# Print the version to build: the tag for a release, otherwise the rclone
# version this is based on with the commit.
case "$GITHUB_REF" in
    refs/tags/v*) echo "${GITHUB_REF#refs/tags/}" ;;
    *) echo "$(cat VERSION)-braid.dev.g$(git rev-parse --short HEAD)" ;;
esac
