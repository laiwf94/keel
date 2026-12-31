#!/usr/bin/env bash
# Prints the path of the previous release's jar, building it from git first if it is not cached.
#
#   PREVIOUS_JAR  a ready jar to use; it is checked and printed as it is.
#   PREVIOUS_REF  the commit of the previous release, by default the last commit of week 7, the
#                 release before versioned wire and disk formats.
#
# A built jar is kept as build/upgrade-drill/keel-<sha>.jar, so later calls print it at once. The
# build runs in a temporary git worktree, which is removed afterwards; its output goes to stderr,
# so stdout holds only the path. Used by scripts/upgrade-drill.sh and ./gradlew upgradeTest.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
previous_ref=${PREVIOUS_REF:-e959b1d}

fail() { printf 'previous-jar: %s\n' "$*" >&2; exit 1; }

if [[ -n ${PREVIOUS_JAR:-} ]]; then
  [[ -f $PREVIOUS_JAR ]] || fail "no $PREVIOUS_JAR"
  echo "$PREVIOUS_JAR"
  exit 0
fi
sha=$(git -C "$repo" rev-parse --verify -q "$previous_ref^{commit}") ||
  fail "$previous_ref is not a commit here; fetch the history or set PREVIOUS_JAR"
jar=$repo/build/upgrade-drill/keel-$sha.jar
if [[ ! -f $jar ]]; then
  printf 'building the previous release jar from %s (%s)\n' "$previous_ref" "$sha" >&2
  worktree=$(mktemp -d)
  trap 'git -C "$repo" worktree remove --force "$worktree" 2>/dev/null || true; rm -rf "$worktree"' EXIT
  git -C "$repo" worktree add --detach -q "$worktree" "$sha" >&2
  (cd "$worktree" && ./gradlew -q jar) >&2
  mkdir -p "$repo/build/upgrade-drill"
  # Copied under a temporary name and moved, so a jar at the final path is always whole.
  cp "$worktree"/build/libs/keel-*.jar "$jar.tmp"
  mv "$jar.tmp" "$jar"
fi
echo "$jar"
