#!/usr/bin/env bash
#
# Copyright Kroxylicious Authors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

# Exercise local-only release preparation with a disposable Git remote.
set -euo pipefail
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
tmp=$(cd "$tmp" && pwd)
trap 'rm -rf "$tmp"' EXIT
export HOME="$tmp" GIT_CONFIG_NOSYSTEM=1 PATH="$tmp/bin:$PATH"
mkdir "$tmp/bin"
# common.sh checks for these tools even though neither script uses them.
for tool in docker kubectl minikube kustomize helm gawk; do
    ln -s "$(type -P false)" "$tmp/bin/$tool"
done
cat > "$tmp/bin/mvn" <<'MVN'
#!/bin/sh
case " $* " in
    *' deploy '*) echo 'Uploaded bundle successfully to Central with deployment id test-id' ;;
    *' versions:set '*)
        if [ "${FAIL_DEVELOPMENT:-}" = true ] && [ "$(git branch --show-current)" = failed ]; then
            exit 1
        fi
        echo "$*" > pom.xml ;;
esac
MVN
chmod +x "$tmp/bin/mvn"
mkdir "$tmp/seed"
cp --parents scripts/{common,open-release-branch,stage-release,update-version-references}.sh \
    changelog/.templates/CHANGELOG.md changelog/unreleased/.gitkeep CHANGELOG.md \
    pom.xml kroxylicious-api/pom.xml kroxylicious-docs/docs/_assets/attributes.adoc \
    compose/kafka-compose.yaml kroxylicious-openmessaging-benchmarks/scripts/setup-cluster.sh \
    performance-tests/docker-compose.yaml kroxylicious-proxy-core/kroxylicious-migrations/README.md "$tmp/seed"
cd "$tmp/seed"
git init -q -b main
git config --global user.name Test
git config --global user.email test@example.com
git add .
git commit -qm fixture
git tag v1.0.0
git clone -q --bare . "$tmp/origin.git"
git clone -q --depth 1 --no-single-branch "file://$tmp/origin.git" "$tmp/work"
cd "$tmp/work"

scripts/open-release-branch.sh -P -t v1.0.0 -n 1.0.1-SNAPSHOT -b release/v1.0
[[ $(git rev-parse release/v1.0^) == "$(git rev-parse v1.0.0)" ]]
[[ -z $(git ls-remote --heads origin release/v1.0) ]]
git push origin release/v1.0
git checkout main

stage=(scripts/stage-release.sh -P -k test -v 1.1.0 -n 1.2.0-SNAPSHOT)
"${stage[@]}" -w work
[[ $(git branch --show-current) == main ]]
[[ $(cat DEPLOYMENT.ID) == test-id && -s .releaseNotes/release-notes_01 ]]
[[ -z $(git ls-remote --heads origin work-rel work) ]]
release=$(git rev-parse work-rel)
development=$(git rev-parse work)
[[ $(git rev-parse work^) == "$release" ]]
git push origin work-rel work
git branch -D work-rel work
[[ $(git rev-parse origin/work-rel) == "$release" ]]
[[ $(git rev-list -n 1 origin/work) == "$development" ]]

if FAIL_DEVELOPMENT=true "${stage[@]}" -w failed; then
    echo 'Expected development version update to fail' >&2
    exit 1
fi
[[ $(git branch --show-current) == main ]]
[[ -z $(git branch --list failed-rel failed) ]]
