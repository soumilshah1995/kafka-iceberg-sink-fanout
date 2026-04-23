#!/bin/bash

# Exit on any error
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# kafka-connect/ sits next to scripts/ under kafka-iceberg-s3-streaming
TARGET_DIR="$(cd "$SCRIPT_DIR/../kafka-connect" && pwd)"

echo "========================================================="
echo "Starting Iceberg Kafka Connect build process..."
echo "Target directory: $TARGET_DIR"
echo "========================================================="

# Create target directory if it doesn't exist
mkdir -p "$TARGET_DIR"
cd "$TARGET_DIR"

# Clean up any existing containers and artifacts
echo "Cleaning up existing artifacts..."
docker rm -f iceberg-build 2>/dev/null || true
rm -rf iceberg *.jar *.zip lib

# Create and run build container
echo "Creating build container and building Iceberg..."
# No -t: works without a TTY (CI, Cursor agent). if/failure path works (set -e does not exit inside if test).
if docker run --name iceberg-build -v "$TARGET_DIR":/workspace eclipse-temurin:17-jdk bash -c '
    set -e
    export DEBIAN_FRONTEND=noninteractive
    cd /workspace &&
    echo "Installing dependencies..." &&
    apt-get update -qq &&
    apt-get install -y -qq git unzip wget &&
    echo "Installing Gradle..." &&
    wget -q https://services.gradle.org/distributions/gradle-8.14.3-bin.zip &&
    unzip -q gradle-8.14.3-bin.zip -d /opt &&
    export PATH=/opt/gradle-8.14.3/bin:$PATH &&
    echo "Cloning Iceberg repository..." &&
    git clone --depth 1 https://github.com/apache/iceberg.git &&
    cd iceberg &&
    echo "Building Iceberg Kafka connector..." &&
    ./gradlew -x test -x integrationTest clean build &&
    echo "Copying Kafka Connect ZIP files..." &&
    mkdir -p /workspace/lib &&
    cp kafka-connect/kafka-connect-runtime/build/distributions/iceberg-kafka-connect-runtime-*.zip /workspace/ 2>/dev/null || true &&
    echo "Extracting connector files..." &&
    cd /workspace &&
    for zip in iceberg-kafka-connect-runtime-*.zip; do
        if [ -f "$zip" ]; then
            unzip -o -q "$zip"
            rm "$zip"
        fi
    done &&
    echo "Cleaning up..." &&
    rm -rf iceberg gradle-*.zip
'; then
    echo "========================================================="
    echo "Build completed successfully!"
    echo "Cleaning up build container..."
    docker rm iceberg-build 2>/dev/null || true

    echo "Available artifacts in $TARGET_DIR:"
    ls -la "$TARGET_DIR"
    echo -e "\nConnector library files in $TARGET_DIR/lib:"
    ls -la "$TARGET_DIR/lib" 2>/dev/null || true

    echo "========================================================="
    echo "Setup completed! Connector files are available in:"
    echo "$TARGET_DIR"
else
    echo "========================================================="
    echo "Build failed!"
    docker rm -f iceberg-build 2>/dev/null || true
    exit 1
fi
