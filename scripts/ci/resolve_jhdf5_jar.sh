#!/usr/bin/env bash
set -euo pipefail

# Use the same tag, hashes and checked cache as the package build.
cd "$(dirname "$0")/../.."
exec ./gradlew -PHICT_JHDF5_SOURCE_MODE=release -PHICT_USE_MAVEN_JHDF5=false -PHICT_REQUIRE_BUNDLED_JHDF5=1 verifyJhdf5Pins
