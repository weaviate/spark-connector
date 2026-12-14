#!/bin/bash

set -euo pipefail

parent_path=$( cd "$(dirname "${BASH_SOURCE[0]}")" ; pwd -P )
cd "$parent_path/.."

for var in GPG_KEY PGP_KEY_HEX PGP_PASSPHRASE SONATYPE_USERNAME SONATYPE_PASSWORD; do
  if [ -z "${!var:-}" ]; then
    echo "Missing required environment variable: $var" >&2
    exit 1
  fi
done

if [ -z "$(find target/sona-staging -type f -name '*.jar' 2>/dev/null)" ]; then
  echo "No staged artifacts in target/sona-staging, run tools/stage_release.sh first" >&2
  exit 1
fi

# Import the key into a throwaway keyring that is removed when the script ends
GNUPGHOME="$(mktemp -d)"
export GNUPGHOME
cleanup() {
  gpgconf --kill gpg-agent 2>/dev/null || true
  rm -rf "$GNUPGHOME"
}
trap cleanup EXIT

echo "$GPG_KEY" | base64 --decode | gpg --batch --import

# Sign the staged artifacts without rebuilding them, then bundle target/sona-staging,
# upload it to Sonatype Central and release it
sbt signStaged sonaRelease
