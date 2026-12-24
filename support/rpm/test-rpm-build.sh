#!/bin/bash
set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Parse command line arguments
ARCH=""
BUILD_ALL=false
EL_VERSION="9"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --el-version)
            EL_VERSION="$2"
            shift 2
            ;;
        --all)
            BUILD_ALL=true
            shift
            ;;
        *)
            ARCH="$1"
            shift
            ;;
    esac
done

# Normalize architecture (macOS returns arm64, RPM uses aarch64)
DETECTED_ARCH=$(uname -m)
if [ "$DETECTED_ARCH" = "arm64" ]; then
    DETECTED_ARCH="aarch64"
fi
ARCH="${ARCH:-$DETECTED_ARCH}"

echo -e "${BLUE}╔════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║  MygramDB RPM Build Verification      ║${NC}"
echo -e "${BLUE}║  EL Version: ${EL_VERSION}                          ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════╝${NC}\n"

# Check if Docker is available
if ! command -v docker &> /dev/null; then
    echo -e "${RED}✗ Docker is not installed${NC}"
    exit 1
fi

echo -e "${GREEN}✓ Docker is available${NC}\n"

# Function to build for a specific architecture
build_for_arch() {
    local TARGET_ARCH=$1
    local DOCKER_PLATFORM=""

    # Map RPM architecture to Docker platform
    case "$TARGET_ARCH" in
        x86_64)
            DOCKER_PLATFORM="linux/amd64"
            ;;
        aarch64)
            DOCKER_PLATFORM="linux/arm64"
            ;;
        *)
            echo -e "${RED}✗ Unsupported architecture: $TARGET_ARCH${NC}"
            echo -e "${YELLOW}Supported architectures: x86_64, aarch64${NC}"
            return 1
            ;;
    esac

    echo -e "${BLUE}Building for architecture: $TARGET_ARCH (platform: $DOCKER_PLATFORM), EL${EL_VERSION}${NC}\n"

    # Build Docker image for RPM building
    echo -e "${YELLOW}Building RPM builder Docker image for $TARGET_ARCH (el${EL_VERSION})...${NC}"
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    ROOT_DIR="$(git rev-parse --show-toplevel)"

    docker buildx build \
        --platform "$DOCKER_PLATFORM" \
        --build-arg EL_VERSION="${EL_VERSION}" \
        --load \
        -f "${SCRIPT_DIR}/Dockerfile.rpmbuild" \
        -t mygramdb-rpmbuild:el${EL_VERSION}-$TARGET_ARCH \
        "$ROOT_DIR"

    if [ $? -ne 0 ]; then
        echo -e "${RED}✗ Failed to build Docker image for $TARGET_ARCH (el${EL_VERSION})${NC}"
        return 1
    fi

    echo -e "${GREEN}✓ Docker image built successfully for $TARGET_ARCH (el${EL_VERSION})${NC}\n"

    # Create dist directory
    mkdir -p "$ROOT_DIR/dist/rpm"

    # Get version from git tag or use default
    VERSION="${MYGRAMDB_VERSION:-$(git describe --tags --abbrev=0 2>/dev/null | sed 's/^v//' || echo "0.0.0")}"
    NAME="mygramdb"
    TARBALL="${NAME}-${VERSION}.tar.gz"

    # Create source tarball
    echo -e "${YELLOW}Creating source tarball...${NC}"
    mkdir -p "$ROOT_DIR/dist/sources"
    git -C "$ROOT_DIR" archive --format=tar.gz --prefix="${NAME}-${VERSION}/" HEAD \
        > "$ROOT_DIR/dist/sources/${TARBALL}"

    # Run RPM build in container
    echo -e "${YELLOW}Running RPM build in container for $TARGET_ARCH (el${EL_VERSION})...${NC}"
    echo -e "${BLUE}Version: ${VERSION}${NC}\n"

    docker run --rm \
        --platform "$DOCKER_PLATFORM" \
        -e MYGRAMDB_VERSION="${VERSION}" \
        -v "$ROOT_DIR/dist/sources:/rpmsources:ro" \
        -v "$ROOT_DIR/dist:/workspace/dist" \
        mygramdb-rpmbuild:el${EL_VERSION}-$TARGET_ARCH

    if [ $? -eq 0 ]; then
        echo -e "\n${GREEN}╔════════════════════════════════════════╗${NC}"
        echo -e "${GREEN}║  RPM Build Complete for $TARGET_ARCH (el${EL_VERSION}) ✓${NC}"
        echo -e "${GREEN}╚════════════════════════════════════════╝${NC}\n"

        echo -e "${BLUE}Generated RPM packages for $TARGET_ARCH (el${EL_VERSION}):${NC}"
        ls -lh "$ROOT_DIR/dist/rpm/"*.el${EL_VERSION}.$TARGET_ARCH.rpm 2>/dev/null || ls -lh "$ROOT_DIR/dist/rpm/"*.el${EL_VERSION}.src.rpm 2>/dev/null || true

        echo -e "\n${YELLOW}To test the RPM package:${NC}"
        echo -e "  docker run --rm -it --platform $DOCKER_PLATFORM -v \$(git rev-parse --show-toplevel)/dist:/dist almalinux:${EL_VERSION} bash"
        echo -e "  # Inside container:"
        # AppStream has the client library on EL10; the key of the MySQL repository there has expired.
        if [ "$EL_VERSION" = 9 ]; then
            echo -e "  dnf install -y https://dev.mysql.com/get/mysql84-community-release-el9-1.noarch.rpm"
            echo -e "  dnf module disable -y mysql"
        fi
        echo -e "  dnf install -y /dist/rpm/mygramdb-*.el${EL_VERSION}.$TARGET_ARCH.rpm"
        echo -e "  mygramdb --version"
        return 0
    else
        echo -e "${RED}✗ RPM build failed for $TARGET_ARCH (el${EL_VERSION})${NC}"
        return 1
    fi
}

# Main execution
if [ "$BUILD_ALL" = true ]; then
    echo -e "${BLUE}Building for all architectures: x86_64, aarch64${NC}\n"

    FAILED_BUILDS=()

    for arch in x86_64 aarch64; do
        echo -e "\n${BLUE}═══════════════════════════════════════${NC}"
        echo -e "${BLUE}Building for $arch${NC}"
        echo -e "${BLUE}═══════════════════════════════════════${NC}\n"

        if ! build_for_arch "$arch"; then
            FAILED_BUILDS+=("$arch")
        fi
    done

    echo -e "\n${BLUE}╔════════════════════════════════════════╗${NC}"
    if [ ${#FAILED_BUILDS[@]} -eq 0 ]; then
        echo -e "${GREEN}║  All Builds Completed Successfully ✓  ║${NC}"
        echo -e "${BLUE}╚════════════════════════════════════════╝${NC}\n"

        echo -e "${BLUE}All generated RPM packages:${NC}"
        ls -lh "$(git rev-parse --show-toplevel)/dist/rpm/"*.rpm
        exit 0
    else
        echo -e "${RED}║  Some Builds Failed ✗                 ║${NC}"
        echo -e "${BLUE}╚════════════════════════════════════════╝${NC}\n"

        echo -e "${RED}Failed architectures: ${FAILED_BUILDS[*]}${NC}"
        exit 1
    fi
else
    build_for_arch "$ARCH"
fi
