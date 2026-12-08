#!/bin/bash

set -euo pipefail

parent_path=$( cd "$(dirname "${BASH_SOURCE[0]}")" ; pwd -P )
cd "$parent_path/.."

for var in GPG_KEY PGP_PASSPHRASE SONATYPE_USERNAME SONATYPE_PASSWORD; do
  if [ -z "${!var:-}" ]; then
    echo "Missing required environment variable: $var" >&2
    exit 1
  fi
done

# import key
echo "$GPG_KEY" | base64 --decode | gpg --batch --import

# Sign and stage artifacts locally
sbt +publishSigned

# Upload the staged bundle to Sonatype Central and release it
sbt sonaRelease
