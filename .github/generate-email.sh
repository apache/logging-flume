#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to you under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Enable strict mode
set -euo pipefail
IFS=$'\n\t'

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" &> /dev/null && pwd)

stderr() {
    echo "$*" 1>&2
}

fail_for_invalid_args() {
    stderr "Invalid arguments!"
    stderr "Expected arguments: <vote|announce> <version> <commitId> <nexusUrl>"
    exit 1
}

# Check arguments
[ $# -ne 4 ] && fail_for_invalid_args

# Constants
PROJECT_NAME="Apache Flume"
PROJECT_SHORT_NAME="Flume"
PROJECT_ID="flume"
PROJECT_SITE="https://logging.apache.org/flume/2.x"
PROJECT_REPO="https://github.com/apache/logging-flume"
PROJECT_VERSION="$2"
PROJECT_STAGING_SITE="https://logging.staged.apache.org/flume/$PROJECT_VERSION"
COMMIT_ID="$3"
NEXUS_URL="$4"
PROJECT_DIST_URL="https://dist.apache.org/repos/dist/dev/logging/$PROJECT_ID/$PROJECT_VERSION"
# The ATR project key of `logging-flume`
ATR_PROJECT="logging-$PROJECT_ID"
# The ATR revision is only known once the release candidate is in ATR
ATR_REVISION="<ATR revision>"

# Check release notes file
RELEASE_NOTES_FILE="$SCRIPT_DIR/../target/generated-site/antora/modules/ROOT/pages/_release-notes/$PROJECT_VERSION.adoc"
[ -f "$RELEASE_NOTES_FILE" ] || {
    stderr "Couldn't find release notes file: $RELEASE_NOTES_FILE"
    exit 1
}

# Converts the AsciiDoc release notes to plain text:
#
# * links to the issues and PRs of this repository become `#123`,
# * links to other GitHub repositories become `apache/logging-flume#123`,
# * other links keep only their text,
# * section anchors are dropped and section titles are underlined.
dump_release_notes() {
    awk "f{print} /^Release date::/{f=1}" "$RELEASE_NOTES_FILE" \
        | sed -r -e 's@'$PROJECT_REPO'/(issues|pull)/([0-9]+)\[[0-9]+\]@#\2@g
                     s@https://github.com/([^/]+)/([^/]+)/(pull|issues)/([0-9]+)\[[^]]*\]@\1/\2#\4@g
                     s@https?://[^ []+\[([^]]*)\]@\1@g' \
        | awk '
            /^\[#/ { next }
            /^=== / { title = substr($0, 5); print title; gsub(/./, "-", title); print title; blank = 0; next }
            /^$/ { if (blank) next; blank = 1; print; next }
            { blank = 0; print }
        ' \
        | sed -e '/./,$!d'
}

case $1 in

vote)
    cat <<EOF
Subject: [VOTE] Release $PROJECT_SHORT_NAME $PROJECT_VERSION

This is a vote to release the $PROJECT_NAME \`$PROJECT_VERSION\`.

Website: $PROJECT_STAGING_SITE
GitHub: $PROJECT_REPO
Commit: $COMMIT_ID
Distribution: $PROJECT_DIST_URL
Nexus: $NEXUS_URL
ATR: https://releases.apache.org/vote/$ATR_PROJECT/$PROJECT_VERSION
ATR manifest: https://releases.apache.org/manifest/$ATR_PROJECT/$PROJECT_VERSION/$ATR_REVISION
Signing key: 0x077e8893a6dcc33dd4a4d5b256e73ba9a0b592d0
KEYS: https://downloads.apache.org/logging/KEYS
Review kit: https://logging.apache.org/logging-parent/release-review-instructions.html

Please download, test, and cast your votes.

[ ] +1, release the artifacts
[ ] +0, abstain
[ ] -1, don't release, because...

You can vote by replying to this email, or through the Apache Trusted Releases (ATR) platform at the ATR link above. The ATR page also lets you download the artifacts, and the ATR manifest lists them with their digests (ATR revision $ATR_REVISION).

This vote is open for 72 hours and will pass unless getting a net negative vote count. All votes are welcome and we encourage everyone to test the release, but only the Logging Services PMC votes are officially counted. At least 3 +1 votes and more positive than negative votes are required.

Release Notes
=============

$(dump_release_notes)
EOF
    ;;

announce)
    cat <<EOF
To: flume-users@logging.apache.org, dev@logging.apache.org
Subject: [ANNOUNCE] $PROJECT_NAME \`$PROJECT_VERSION\` released

The Apache Logging Services team is pleased to announce the \`$PROJECT_VERSION\` release of ${PROJECT_NAME}. Apache Flume is a distributed, reliable, and available service for efficiently collecting, aggregating, and moving large amounts of log data. For further information (support, download, etc.) see the project website[1]. The release can be downloaded from the download page[2].

[1] $PROJECT_SITE/index.html
[2] $PROJECT_SITE/download.html

Release Notes
=============

$(dump_release_notes)
EOF
    ;;

*) fail_for_invalid_args

esac
