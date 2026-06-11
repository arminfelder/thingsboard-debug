#!/usr/bin/env bash
# Build ThingsBoard cloud docker images from source.
set -euo pipefail

CLOUD_SRC_DIR="${CLOUD_SRC_DIR:-/home/armin/projects/contrib/thingsboard_src2}"
TB_VERSION="${TB_VERSION:-4.3.0}"
export JAVA_HOME="${JAVA_HOME_17:-/usr/lib/jvm/java-17-openjdk-amd64}"

echo ">>> Building ThingsBoard cloud from $CLOUD_SRC_DIR (JAVA_HOME=$JAVA_HOME)"
cd "$CLOUD_SRC_DIR"
mvn clean install -DskipTests -Dlicense.skip=true -Ddockerfile.skip=false

echo ">>> Verifying images"
for img in tb-node tb-mqtt-transport tb-http-transport tb-js-executor tb-web-ui; do
    docker image inspect "thingsboard/${img}:${TB_VERSION}" >/dev/null
    echo "OK thingsboard/${img}:${TB_VERSION}"
done
