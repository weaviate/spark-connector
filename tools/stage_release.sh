#!/bin/bash

set -euo pipefail

parent_path=$( cd "$(dirname "${BASH_SOURCE[0]}")" ; pwd -P )
cd "$parent_path/.."

# Stage unsigned artifacts locally in target/sona-staging.
# Signing happens later in tools/publish_release.sh, in a job that doesn't run the build.
rm -rf target/sona-staging
sbt +publish

if [ -z "$(find target/sona-staging -type f -name '*.jar')" ]; then
  echo "sbt +publish staged no jars in target/sona-staging" >&2
  exit 1
fi
