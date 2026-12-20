// Written by .github/scripts/default-image.sh. Do not edit by hand: change
// the image by running the script, which the release workflow does with the
// image it has just published.

package stratus

// DefaultImage is the stratus image of this module's own version. The module
// is released with stratus, under the same version, and the release sets this
// to the image it published: module v1.2.3 starts stratus 1.2.3. Between
// releases, on main, it is the edge image, built from main.
const DefaultImage = "stratusemulator/stratus:edge"
