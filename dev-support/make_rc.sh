#!/usr/bin/env bash

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# Script that assembles artifacts for release candidates.
# Run without arguments for help.
#
# Presumes your settings.xml all set up so can sign artifacts published to mvn, etc.

set -e -u -o pipefail
# Set mvn and mvnopts
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
source "${DIR}/find_maven.sh"
mvnopts="-Xmx1g"
if [ "$MAVEN_OPTS" != "" ]; then
  mvnopts="${MAVEN_OPTS}"
fi

mvnGet() {
  ${MVN} -q -Dexec.executable="echo" -Dexec.args="\${${1}}" --non-recursive \
    org.codehaus.mojo:exec-maven-plugin:exec 2>/dev/null
}

# Verify year in NOTICE
declare -i YEAR=$(grep -m1 "^Copyright" NOTICE | sed -e 's/^Copyright [^ ]*\([0-9]\{4\}\) The Apache Software Foundation/\1/')
declare -i CURRENT_YEAR=$(date +%Y)
if [[ $YEAR != $CURRENT_YEAR ]]; then
  echo "Please update year in NOTICE from $YEAR to $CURRENT_YEAR, and commit the file"
  exit 1
fi

if [[ -z "${RATISVERSION:-}" ]]; then
  echo "Please set the RATISVERSION environment variable (eg. export RATISVERSION=0.3.0)"
  exit 1
fi

if [[ -n "${RC:-}" ]]; then
  RC=${RC#-} # accept with dash, but remove it
fi

if [[ -z "${RC:-}" ]]; then
  echo "Please set the RC number (without dash). (eg. export RC='rc2')"
  exit 1
fi

if [[ -z "${CODESIGNINGKEY:-}" ]]; then
  echo "Please specify your signing key ID in the CODESIGNINGKEY environment variable"
  exit 1
fi

git_repo=ratis
atr_project=ratis
expected_name="Apache Ratis"
svn_dir=ratis
git_tag_prefix="ratis-"

# Check project name
projectname=$(mvnGet project.name)
if [[ "${projectname}" == "${expected_name}" ]]; then
  echo
  echo "Prepare release artifacts for $projectname ${RATISVERSION}-${RC}"
  echo
else
  echo "Unexpected project name \"${projectname}\"."
  echo
  echo "Please run this script ($0) in the root directory of ${expected_name}."
  exit 1
fi


# Set projectdir and archivedir
projectdir=$(pwd)
echo "Project dir: ${projectdir}"

# Set repodir
repodir=${MVN_REPO_DIR:-${projectdir}/../$(basename "${projectdir}").repository}
mkdir -p "${repodir}"
repodir=$(cd ${repodir} > /dev/null && pwd -P)
echo "Repo dir: ${repodir}"

WORKINGDIR="${projectdir}/../$(basename "${projectdir}").${RATISVERSION}-${RC}"
mkdir -p "$WORKINGDIR"
WORKINGDIR=$(cd ${WORKINGDIR} > /dev/null && pwd -P)
echo "Archive dir: ${WORKINGDIR}"

artifactid=$(mvnGet project.artifactId)
src_tar_prefix="apache-${artifactid}-${RATISVERSION}-src/"
src_tar_filename="apache-${artifactid}-${RATISVERSION}-src.tar.gz"
src_tar="${WORKINGDIR}/${src_tar_filename}"
bin_tar_filename="apache-${artifactid}-${RATISVERSION}-bin.tar.gz"
bin_tar="${WORKINGDIR}/${bin_tar_filename}"

mvnFun() {
  MAVEN_OPTS="${mvnopts}" ${MVN} -Dmaven.repo.local="${repodir}" "$@"
}

release_opts="-DskipTests=true -Prelease -Papache-release -Dgpg.keyname=${CODESIGNINGKEY}"

1-prepare-src() {
  cd "$projectdir"
  git reset --hard
  git clean -fdx
  mvnFun versions:set -DnewVersion="$RATISVERSION" -DprocessAllModules
  git commit -a -m "[RELEASE] Update version to $RATISVERSION" || echo "<version> up to date, nothing to commit"

  git config user.signingkey "${CODESIGNINGKEY}"
  git tag -s -m "Release $RATISVERSION $RC" "${git_tag_prefix}${RATISVERSION}${RC}"
  git reset --hard "${git_tag_prefix}${RATISVERSION}${RC}"

  git clean -fdx

  mvnFun ${release_opts} clean install

  cp "$projectdir/ratis-assembly/target/ratis-assembly-${RATISVERSION}-bin.tar.gz" "${bin_tar}"
  cp "$projectdir/ratis-assembly/target/ratis-assembly-${RATISVERSION}-src.tar.gz" "${src_tar}"

  for i in "${bin_tar}" "${src_tar}"; do
    gpg -u "${CODESIGNINGKEY}" --armor --output "${i}.asc" --detach-sig "${i}"
    shasum -a 512 "${i}" > "${i}.sha512"
  done
}

2-verify-bin() {
  tar zvxf "${src_tar}" -C "$WORKINGDIR"
  pushd "${WORKINGDIR}/${src_tar_prefix}"
  mvnFun ${release_opts} clean verify "$@"
  popd
}

3-publish-mvn() {
  cd "$projectdir"
  mvnFun ${release_opts} clean verify artifact:compare deploy:deploy -DdeployAtEnd=true "$@"
}

4-atr-steps() {
  # this does not perform any steps, only shows them
  # see https://releases.apache.org/docs/client-guide for usage instructions

  set +x

  # start draft
  echo "atr release start ${atr_project} ${RATISVERSION}"

  # upload files
  for f in "${bin_tar_filename}" "${src_tar_filename}"; do
    for ext in "" ".sha512" ".asc"; do
      echo "atr upload ${atr_project} ${RATISVERSION} ${f}${ext} ${WORKINGDIR}/${f}${ext}"
    done
  done

  # review checks
  echo "atr check wait ${atr_project} ${RATISVERSION} --timeout 300"
  echo "atr check status ${atr_project} ${RATISVERSION} --verbose"
  echo "atr list ${atr_project} ${RATISVERSION}"
}

5-publish-git(){
  if [[ -n "${CI:-}" ]]; then
    echo "Error: publish step should not be run in CI" >&2
    exit 1
  fi

  cd "$projectdir"
  git push git@github.com:apache/${git_repo}.git HEAD:"release-${RATISVERSION}"
  git push git@github.com:apache/${git_repo}.git "${git_tag_prefix}${RATISVERSION}-${RC}"
}

6-publish-svn() {
  if [[ -n "${CI:-}" ]]; then
    echo "Error: publish step should not be run in CI" >&2
    exit 1
  fi

  SVNDISTDIR="${SVNDISTDIR:-$projectdir/../svndist-${git_repo}}"
  if [[ ! -d "$SVNDISTDIR" ]]; then
    svn co https://dist.apache.org/repos/dist/dev/${svn_dir} "$SVNDISTDIR"
  fi

  RCDIR="${SVNDISTDIR}/${RATISVERSION}/${RC}"
  mkdir -p "$RCDIR"
  cp -v "${bin_tar}" "${bin_tar}.asc" "${bin_tar}.sha512" "${RCDIR}"/
  cp -v "${src_tar}" "${src_tar}.asc" "${src_tar}.sha512" "${RCDIR}"/
  cd "${SVNDISTDIR}"
  svn add "${RATISVERSION}" || svn add "${RATISVERSION}/${RC}"
  svn commit -m "Propose ${projectname} release ${RATISVERSION}-${RC}"
}

7-draft-vote() {
  local staging_repo="${1:-}"
  if [[ -z "${staging_repo}" ]]; then
    echo "Missing required argument: repository ID"
    echo "Example: orgapacheratis-1179"
    exit 1
  fi
  cd "$projectdir"
  cat <<EOF
Subject: [VOTE] ${projectname} Release ${RATISVERSION} ${RC}

Hi Apache Ratis community,

I am calling a vote for ${projectname} Release ${RATISVERSION} ${RC}.

The git tag to be voted upon:
https://github.com/apache/${git_repo}/tree/${git_tag_prefix}${RATISVERSION}-${RC}

The git commit hash:
$(git rev-parse HEAD)

Source tarball can be found at:
https://dist.apache.org/repos/dist/dev/${svn_dir}/${RATISVERSION}/${RC}/

The fingerprint of the PGP key the release artifacts are signed with:
$(gpg --fingerprint "${CODESIGNINGKEY}" | grep -o '\w\{4\} \w\{4\} \w\{4\} \w\{4\} \w\{4\}  \w\{4\} \w\{4\} \w\{4\} \w\{4\} \w\{4\}')

My public key to verify signatures can be found in:
https://dist.apache.org/repos/dist/release/ratis/KEYS

Maven artifacts are staged at:
https://repository.apache.org/content/repositories/${staging_repo}

This vote will remain open for at least 72 hours.

Please vote on releasing this RC. Thank you in advance.

[ ] +1 approve
[ ] +0 no opinion
[ ] -1 disapprove (and reason why)
EOF
}

if [ "$#" -lt 1 ]; then
  cat << EOF

Please choose from available phases (eg. make_rc.sh 1-prepare-src):

   1-prepare-src:  This is the first step. It modifies the mvn version, creates the git tag and
                   builds the project to create the source artifacts.
                   It also creates the signatures/checksum files.
                   IT INCLUDES A GIT RESET + CLEAN. ALL LOCAL CHANGES WILL BE LOST!
                   Artifacts are copied to $WORKINGDIR.

   2-verify-bin:   The source artifact is extracted and built from scratch in $WORKINGDIR.
                   This is an additional check as the the released source artifact should be enough to build the whole project.

   3-publish-mvn:  Performs the final build, and uploads the artifacts to the maven staging repository.
                   For the first time, you can follow the instructions to setup your local environment at:
                   https://infra.apache.org/publishing-maven-artifacts.html

   4-atr-steps:    Print commands to run for drafting the release in ATR and uploading files.

   5-publish-git:  Only do it if everything is fine. It pushes the rc tag and release branch to the repository.

   6-publish-svn:  This step copies all required artifacts to the svn directory, and
                   uploads the artifacts to the apache dev staging area.
                   Not needed when using ATR and uploading artifacts in some other way.

   7-draft-vote:   Prints draft vote email.  Requires argument: staging Maven repository ID (e.g. orgapacheratis-1179).
                   Not needed when using ATR, which can draft and send the email.

The next steps of the release process are not scripted:

   8. Close the staging maven repository at https://repository.apache.org/
      Use your Apache credentials to login to this tool.

   9. Send the vote mail to the dev@ratis.a.o list

   10. Summarize the vote after the given period.

   11. (If the vote passed): Move the staged artifacts in svn from the dev area to the dist area.

   12. Publish maven repository at https://repository.apache.org/

   13. Add the git tag ${git_tag_prefix}${RATISVERSION} to the same commit as the final RC that passed the vote.
       For example, if ${git_tag_prefix}${RATISVERSION}-${RC} passed the vote, tag ${git_tag_prefix}${RATISVERSION}
       the commit referenced by ${git_tag_prefix}${RATISVERSION}-${RC}.
       Make sure to push the tag to github.com/apache/${git_repo}

   14. Update versions in Jira:
       - mark $RATISVERSION as released
       - create next patch version
       - also create next minor version if this is .0 release
       https://issues.apache.org/jira/plugins/servlet/project-config/RATIS/administer-versions

   15. Add release information to report database: https://reporter.apache.org/addrelease.html?ratis

   16. Update version in pom.xml to the next SNAPSHOT version

   17. Update Ratis website by following instruction at https://github.com/apache/ratis/blob/asf-site-source/README.md

   18. Announce the release on user@ratis.apache.org



EOF
else
  set -x
  func="$1"
  shift
  eval "$func" "$@"
fi
