#!/usr/bin/env bash
#
# Copyright Kroxylicious Authors.
#
# Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

set -e
set -o pipefail
SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
. "${SCRIPT_DIR}/common.sh"
# Tmp fix - revert the nounset change made by common to match the expectations of this script.
set +u

REPOSITORY="origin"
PUSH=true
BRANCH_FROM="main"
WORK_BRANCH_NAME="release-work-$(openssl rand -hex 12)"
RELEASE_NOTES_DIR=${RELEASE_NOTES_DIR:-.releaseNotes}
CHANGELOG_LINK_PREFIX="https://github.com/kroxylicious/kroxylicious"
while getopts ":Pl:v:b:k:r:n:w:c:h" opt; do
  case $opt in
    v) RELEASE_VERSION="${OPTARG}"
    ;;
    n) NEXT_VERSION="${OPTARG}"
    ;;
    b) BRANCH_FROM="${OPTARG}"
    ;;
    r) REPOSITORY="${OPTARG}"
    ;;
    k) GPG_KEY="${OPTARG}"
    ;;
    l) RELCAND_ID_LABEL="${OPTARG}"
    ;;
    w) WORK_BRANCH_NAME="${OPTARG}"
    ;;
    c) CHANGELOG_LINK_PREFIX="${OPTARG}"
    ;;
    P) PUSH=false
    ;;
    h)
      1>&2 cat << EOF
usage: $0 -k keyid -v version [-l relcand-label] [-b branch] [-r repository] [-c changelog-link-prefix] [-P] [-h]
 -k short key id used to sign the release
 -v version number e.g. 0.3.0
 -b branch to release from (defaults to 'main')
 -n development version e.g. 0.4.0-SNAPSHOT
 -l Release candidate label to be applied to the PR.
 -r the remote name of the kroxylicious repository (defaults to 'origin')
 -w release work branch
 -c URL prefix for issue/PR links in the changelog (defaults to https://github.com/kroxylicious/kroxylicious)
 -P keep both branches locally without pushing or creating a PR (-l optional)
 -h this help message
EOF
      exit 1
    ;;
    \?) echo "Invalid option -$opt ${OPTARG}" >&2
    exit 1
    ;;
  esac
done

if [[ "${PUSH}" == "true" && -z "${RELCAND_ID_LABEL}" ]]; then
    echo "No run id label. Please specify -l <run id label>" 1>&2
    exit 1
fi

if [[ -z "${GPG_KEY}" ]]; then
    echo "GPG_KEY not set unable to sign the release. Please specify -k <YOUR_GPG_KEY>" 1>&2
    exit 1
fi

if [[ -z ${RELEASE_VERSION} ]]; then
  echo "No version specified, aborting"
  exit 1
fi

if [[ "${PUSH}" == "true" ]] && ! command -v gh &> /dev/null
then
    echo "gh command could not be found."
    exit 1
fi

GREEN='\033[0;32m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

TEMPORARY_RELEASE_BRANCH=""
PREPARE_DEVELOPMENT_BRANCH=""
STAGE_SUCCEEDED=false
ORIGINAL_GH_DEFAULT_REPO=""
ORIGINAL_WORKING_BRANCH=$(git branch --show-current)

cleanup() {
    if [[ -n ${ORIGINAL_WORKING_BRANCH} ]]; then
        git checkout "${ORIGINAL_WORKING_BRANCH}" || true
    fi

    if [[ ${ORIGINAL_GH_DEFAULT_REPO} ]]; then
      gh repo set-default "${ORIGINAL_GH_DEFAULT_REPO}"
    fi

    if [[ "${PUSH}" == "true" || "${STAGE_SUCCEEDED}" != "true" ]]; then
        # Note that git branch -D echos the sha of the deleted branch to
        # stdout.  This is great for debugging the release process as it
        # lets the developer restore to the state of the tree.
        if [[ ${TEMPORARY_RELEASE_BRANCH} ]]; then
            git branch -D "${TEMPORARY_RELEASE_BRANCH}" || true
        fi

        if [[ ${PREPARE_DEVELOPMENT_BRANCH} ]]; then
            git branch -D "${PREPARE_DEVELOPMENT_BRANCH}" || true
        fi
    fi
}

trap cleanup EXIT

git stash --all
echo "Creating release branch from ${BRANCH_FROM}"
git fetch -q "${REPOSITORY}"

TEMPORARY_RELEASE_BRANCH="${WORK_BRANCH_NAME}-rel"
git checkout -b "${TEMPORARY_RELEASE_BRANCH}" "${REPOSITORY}/${BRANCH_FROM}"

echo "Versioning Kroxylicious as ${RELEASE_VERSION}"
"${SCRIPT_DIR}/update-version-references.sh" -v "${RELEASE_VERSION}" -g "v${RELEASE_VERSION}"
${SED} -i "s|\\\${changelog.link.prefix}|${CHANGELOG_LINK_PREFIX}|g" changelog/.templates/CHANGELOG.md
mvn --quiet dev.logchange:logchange-maven-plugin:release
# logchange:release rewrites the CHANGELOG template and empties changelog/unreleased,
# deleting the .gitkeep that keeps the directory tracked. Restore both.
git checkout -- changelog/.templates/CHANGELOG.md changelog/unreleased/.gitkeep
git add changelog/ CHANGELOG.md

echo "Validating things still build"
mvn --quiet --batch-mode clean install --activate-profiles quick

RELEASE_TAG="v${RELEASE_VERSION}"

echo "Committing release to git"
git commit --message "Release version ${RELEASE_TAG}" --signoff

echo "Deploying release"

MVN_DEPLOY_OUTPUT=$(mktemp)
mvn --activate-profiles release,dist -DskipTests=true -DskipDocs=true -DskipContainerImageBuild=true -DreleaseSigningKey="${GPG_KEY}" -DprocessAllModules=true deploy | tee ${MVN_DEPLOY_OUTPUT}
DEPLOYMENT_ID=$(awk -F'[ .]' '/Uploaded bundle successfully/ {print $9}' < ${MVN_DEPLOY_OUTPUT})

if [[ -z "${DEPLOYMENT_ID}" ]]; then
     echo "Failed to find Central Publishing Portal deployment id in Maven deploy output" 1>&2
     exit 1
fi

echo "Found Central Publishing Portal deployment id: ${DEPLOYMENT_ID}"
echo "${DEPLOYMENT_ID}" > DEPLOYMENT.ID

echo "Release deployed. Extracting release notes in: ${RELEASE_NOTES_DIR}"
mkdir -p "${RELEASE_NOTES_DIR}"
csplit --silent --prefix "${RELEASE_NOTES_DIR}/release-notes_" CHANGELOG.md "/^## /" '{*}'

echo "Preparing for development of ${NEXT_VERSION}"
PREPARE_DEVELOPMENT_BRANCH="${WORK_BRANCH_NAME}"
git checkout -b "${PREPARE_DEVELOPMENT_BRANCH}" "${TEMPORARY_RELEASE_BRANCH}"

"${SCRIPT_DIR}/update-version-references.sh" -v "${NEXT_VERSION}" -g "${BRANCH_FROM}" -a "${RELEASE_VERSION}"

git commit --message "Start next development version" --signoff

if [[ "${PUSH}" == "true" ]]; then
    ORIGINAL_GH_DEFAULT_REPO=$(gh repo set-default -v | (grep -v 'no default repository' || true))
    gh repo set-default "$(git remote get-url "${REPOSITORY}")"

    BODY="Release version ${RELEASE_VERSION}"

    # Workaround https://github.com/cli/cli/issues/2691
    git push "${REPOSITORY}" "${TEMPORARY_RELEASE_BRANCH}" "${PREPARE_DEVELOPMENT_BRANCH}"

    echo "Creating pull request to merge the released version."
    gh pr create --head "${PREPARE_DEVELOPMENT_BRANCH}" \
                 --base "${BRANCH_FROM}" \
                 --title "Kroxylicious release version ${RELEASE_VERSION} development version ${NEXT_VERSION}" \
                 --body "${BODY}" \
                 --repo "$(gh repo set-default -v)" \
                 --label "${RELCAND_ID_LABEL}"
fi

STAGE_SUCCEEDED=true
