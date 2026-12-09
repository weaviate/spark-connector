#!/bin/bash

set -euo pipefail

parent_path=$( cd "$(dirname "${BASH_SOURCE[0]}")" ; pwd -P )
cd "$parent_path/.."

for var in SONATYPE_USERNAME SONATYPE_PASSWORD; do
  if [ -z "${!var:-}" ]; then
    echo "Missing required environment variable: $var" >&2
    exit 1
  fi
done

if [ -z "$(find target/sona-staging -type f -name '*.jar' 2>/dev/null)" ]; then
  echo "No staged artifacts in target/sona-staging, run tools/stage_release.sh first" >&2
  exit 1
fi

# Upload the staged bundle to Sonatype Central and release it
sbt sonaRelease
