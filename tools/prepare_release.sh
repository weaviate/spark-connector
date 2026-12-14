#!/bin/bash

set -euo pipefail

print_usage() {
  echo "Usage: $0 <version> [--remote=<remote_name>]"
  echo "Example:"
  echo "$0 1.5.1"
  echo "$0 1.5.1 --remote=upstream"
  echo ""
  echo "Creates a prepare-release-<version> branch from main, sets the release"
  echo "version, tags it as v<version>, moves to the next -SNAPSHOT version,"
  echo "pushes the branch and opens a PR."
  echo "The tag is not pushed: push it after the PR is merged to start the release."
}

if [ "$#" -lt 1 ]; then
  print_usage
  exit 1
fi

VERSION="$1"
shift

REMOTE="origin"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --remote=*)
      REMOTE="${1#--remote=}"
      ;;
    *)
      echo "Unknown argument: '$1'"
      print_usage
      exit 1
      ;;
  esac
  shift
done

BASE_BRANCH="main"
REQUIRED_TOOLS="sbt git gh"

if test -z "$VERSION"; then
  echo "Missing version parameter."
  print_usage
  exit 1
fi

if ! [[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.-]+)?$ ]]; then
  echo "Invalid version: '$VERSION'. Expected format: 1.2.3 (optionally with a -suffix)."
  exit 1
fi

for tool in $REQUIRED_TOOLS; do
  if ! hash "$tool" 2>/dev/null; then
    echo "This script requires '$tool', but it is not installed."
    exit 1
  fi
done

if git rev-parse "v$VERSION" >/dev/null 2>&1; then
  echo "Cannot prepare release, a release for $VERSION already exists"
  exit 1
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RELEASE_BRANCH="prepare-release-$VERSION"
TAG="v$VERSION"

echo "==> Starting release process for $VERSION"

if [ -n "$(git status --porcelain)" ]; then
  echo "Error: working tree has uncommitted changes. Commit, stash, or clean them before running this script."
  git status --short
  exit 1
fi

echo "==> Fetching latest changes from remote '$REMOTE'"
if ! git fetch "$REMOTE"; then
  echo "Error: 'git fetch $REMOTE' failed."
  exit 1
fi

if git show-ref --verify --quiet "refs/heads/$RELEASE_BRANCH"; then
  echo "Error: branch '$RELEASE_BRANCH' already exists. Delete it with 'git branch -D $RELEASE_BRANCH' and retry."
  exit 1
fi

echo "==> Checking out '$BASE_BRANCH' and fast-forwarding it to '$REMOTE/$BASE_BRANCH'"
git checkout "$BASE_BRANCH"
if ! git merge --ff-only "$REMOTE/$BASE_BRANCH"; then
  echo "Error: 'git merge --ff-only $REMOTE/$BASE_BRANCH' failed."
  exit 1
fi

echo "==> Creating release branch '$RELEASE_BRANCH'"
git checkout -b "$RELEASE_BRANCH"

# Restores the state from before the run so that the release can be retried:
# drops the release branch with its changes and the tag created by sbt release.
abort_release() {
  trap - ERR
  trap '' INT TERM
  echo ""
  echo "Error: $1. Fix the problem first and then retry the release process."
  echo "==> Discarding changes and removing release branch '$RELEASE_BRANCH'"
  git reset --hard --quiet
  git clean -fd --quiet
  git checkout "$BASE_BRANCH"
  git branch -D "$RELEASE_BRANCH"
  if git show-ref --verify --quiet "refs/tags/$TAG"; then
    echo "==> Removing tag '$TAG'"
    git tag -d "$TAG"
  fi
  exit 1
}

STEP="updating README.md"
trap 'abort_release "$STEP ended with an error"' ERR
trap 'abort_release "$STEP was interrupted"' INT TERM

echo "==> Updating version in README.md to $VERSION"
sed -i '' "s/^spark-shell --jars spark-connector-assembly-.*/spark-shell --jars spark-connector-assembly-$VERSION.jar/" README.md
sed -i '' "s#\./target/scala-2\.13/spark-connector-assembly-[^\`]*\.jar#./target/scala-2.13/spark-connector-assembly-$VERSION.jar#" README.md
if ! git diff --quiet README.md; then
  git commit -a -m "Setting version in README.md to $VERSION"
fi

STEP="sbt release"
echo "==> Setting release version and creating tag '$TAG'"
sbt "release with-defaults release-version $VERSION"
trap - ERR INT TERM

PR_TITLE="prepare release $VERSION"

echo "==> Pushing branch '$RELEASE_BRANCH' to remote '$REMOTE'"
git push --set-upstream "$REMOTE" "$RELEASE_BRANCH"

PR_BODY="After this PR is merged with a merge commit (not squash), push the tag to start the release:
\`git push $REMOTE $TAG\`"

echo "==> Creating prepare release PR against '$BASE_BRANCH'"
PR_LINK="$(gh pr create \
  --base "$BASE_BRANCH" \
  --head "$RELEASE_BRANCH" \
  --title "$PR_TITLE" \
  --body "$PR_BODY")"

echo ""
echo "Success: prepare release PR opened for $VERSION."
echo ">>>   Prepare release PR: $PR_LINK"
echo ">>>   After merging it with a merge commit (not squash), push the tag to start the release: git push $REMOTE $TAG"
