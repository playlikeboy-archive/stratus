#!/usr/bin/env bash
# Writes testcontainers/image.go, the file that holds the Testcontainers
# module's DefaultImage, for the image given as the only argument:
#
#   .github/scripts/default-image.sh stratusemulator/stratus:1.2.3
#
# The release workflow runs it with the image it has just published, in the
# commit it tags testcontainers/vX.Y.Z. On main the file names the edge image;
# CI checks that it is what this script writes for it.
set -euo pipefail

image=${1:?usage: default-image.sh <image>, for example stratusemulator/stratus:1.2.3}
# A repository and a tag, edge or a version: nothing else can be a default.
if [[ ! $image =~ ^[a-z0-9]+([./-][a-z0-9]+)*:(edge|[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?)$ ]]; then
  echo "default-image.sh: $image is not <repository>:edge or <repository>:<version>" >&2
  exit 1
fi

cd "$(dirname "$0")/../.."
cat > testcontainers/image.go <<GO
// Written by .github/scripts/default-image.sh. Do not edit by hand: change
// the image by running the script, which the release workflow does with the
// image it has just published.

package stratus

// DefaultImage is the stratus image of this module's own version. The module
// is released with stratus, under the same version, and the release sets this
// to the image it published: module v1.2.3 starts stratus 1.2.3. Between
// releases, on main, it is the edge image, built from main.
const DefaultImage = "$image"
GO
