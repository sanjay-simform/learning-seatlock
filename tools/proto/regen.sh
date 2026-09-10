#!/usr/bin/env bash
# Regenerate libs/contracts from proto/. Run after any .proto edit.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../proto"
PATH="$PWD/../node_modules/.bin:$PATH"
buf lint
buf generate
echo "generated -> libs/contracts/src/gen"
