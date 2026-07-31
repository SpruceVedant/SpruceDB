#!/bin/sh
set -eu

PROJECT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

cd "$PROJECT_DIR"
mvn --batch-mode --no-transfer-progress package
echo "Built $PROJECT_DIR/target/sprucedb-0.1.0.jar"
