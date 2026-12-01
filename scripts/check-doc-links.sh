#!/usr/bin/env bash

set -o errexit
set -o pipefail
set -o nounset

# Needs lychee (https://lychee.cli.rs), config in .github/workflows/lychee.toml
lychee --config .github/workflows/lychee.toml './**/*.md'
