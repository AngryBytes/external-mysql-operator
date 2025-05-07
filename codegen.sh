#!/bin/bash
set -euo pipefail

cd "$(dirname "$0")"

source ./codegen/kube_codegen.sh

kube::codegen::gen_helpers \
  --boilerplate /dev/null \
  ./pkg/apis

kube::codegen::gen_client \
  --with-watch \
  --boilerplate /dev/null \
  --output-dir ./pkg/generated \
  --output-pkg angrybytes.com/external-mysql-operator/pkg/generated \
  ./pkg/apis
