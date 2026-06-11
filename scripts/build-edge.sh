#!/usr/bin/env bash
# Build ThingsBoard Edge docker image from source.
set -euo pipefail

EDGE_SRC_DIR="${EDGE_SRC_DIR:-/home/armin/projects/contrib/thingsboard-edge}"
TB_EDGE_VERSION="${TB_EDGE_VERSION:-4.3.0EDGE}"
export JAVA_HOME="${JAVA_HOME_17:-/usr/lib/jvm/java-17-openjdk-amd64}"

echo ">>> Building ThingsBoard Edge from $EDGE_SRC_DIR (JAVA_HOME=$JAVA_HOME)"
cd "$EDGE_SRC_DIR"
mvn clean install -DskipTests -Dlicense.skip=true -Ddockerfile.skip=false

echo ">>> Verifying image"
docker image inspect "thingsboard/tb-edge-node:${TB_EDGE_VERSION}" >/dev/null
echo "OK thingsboard/tb-edge-node:${TB_EDGE_VERSION}"
