#!/bin/bash
#
# Run clang-tidy on all .cpp files in src/ directory
# Uses directory-specific .clang-tidy configurations
# Filters output to show only project code warnings
#
# Usage:
#   ./run-clang-tidy.sh         # Check all files
#   ./run-clang-tidy.sh --diff  # Check only changed files (git diff)
#   ./run-clang-tidy.sh --diff main  # Check files changed from main branch
#

set -e

# Parse command line arguments
DIFF_MODE=false
DIFF_BASE=""

while [[ $# -gt 0 ]]; do
  case $1 in
    --diff)
      DIFF_MODE=true
      if [[ -n $2 && $2 != --* ]]; then
        DIFF_BASE="$2"
        shift
      fi
      shift
      ;;
    *)
      echo "Unknown option: $1"
      echo "Usage: $0 [--diff [base-branch]]"
      exit 1
      ;;
  esac
done

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Get project root directory
PROJECT_DIR=$(git rev-parse --show-toplevel 2>/dev/null || pwd)

# Function to get changed files
get_changed_files() {
  local base="$1"
  local files=""

  if [ -n "$base" ]; then
    # Compare against specified branch
    files=$(git diff --name-only "$base"...HEAD 2>/dev/null || git diff --name-only "$base" 2>/dev/null || echo "")
  else
    # Get staged + unstaged changes
    files=$(git diff --name-only HEAD 2>/dev/null || echo "")
    # Also include staged files
    staged=$(git diff --cached --name-only 2>/dev/null || echo "")
    files=$(echo -e "$files\n$staged" | sort -u)
  fi

  # Filter only .cpp files in src/ directory and convert to absolute paths
  echo "$files" | grep -E '^src/.*\.cpp$' | sed "s|^|$PROJECT_DIR/|" || true
}

# Get list of files to check
if [ "$DIFF_MODE" = true ]; then
  # A base this repository cannot resolve is a broken invocation, not an empty
  # diff. Swallowed, it reports "nothing changed" and exits clean, so the caller
  # believes the changed files were checked when none were. Checked here rather
  # than inside get_changed_files, which runs in a command substitution where an
  # exit would end only that subshell.
  if [ -n "$DIFF_BASE" ] && ! git rev-parse --verify -q "${DIFF_BASE}^{commit}" > /dev/null; then
    echo -e "${RED}Cannot resolve the diff base '${DIFF_BASE}'${NC}" >&2
    echo "The commit is missing from this clone; fetch the history it needs." >&2
    exit 2
  fi

  FILES_TO_CHECK=$(get_changed_files "$DIFF_BASE")

  if [ -z "$FILES_TO_CHECK" ]; then
    echo -e "${GREEN}No .cpp files changed in src/ directory${NC}"
    echo "Nothing to check!"
    exit 0
  fi

  FILE_COUNT=$(echo "$FILES_TO_CHECK" | wc -l | tr -d ' ')
  echo "Diff mode: checking $FILE_COUNT changed file(s)"
  if [ -n "$DIFF_BASE" ]; then
    echo "Base: $DIFF_BASE"
  else
    echo "Base: current changes (staged + unstaged)"
  fi
  echo ""
else
  # Check all files (original behavior)
  FILES_TO_CHECK=$(find "$PROJECT_DIR/src" -name "*.cpp" | sort)
  FILE_COUNT=$(echo "$FILES_TO_CHECK" | wc -l | tr -d ' ')
  echo "Full mode: checking all $FILE_COUNT file(s) in src/"
  echo ""
fi

# Find clang-tidy with multiple fallback paths for macOS
CLANG_TIDY=""

# 1. Check if clang-tidy is in PATH
if command -v clang-tidy &> /dev/null; then
  CLANG_TIDY="clang-tidy"
# 2. Check Homebrew paths (Apple Silicon)
elif [ -f "/opt/homebrew/opt/llvm/bin/clang-tidy" ]; then
  CLANG_TIDY="/opt/homebrew/opt/llvm/bin/clang-tidy"
# 3. Check Homebrew paths (Intel Mac)
elif [ -f "/usr/local/opt/llvm/bin/clang-tidy" ]; then
  CLANG_TIDY="/usr/local/opt/llvm/bin/clang-tidy"
# 4. Check versioned LLVM installations (Apple Silicon)
elif [ -d "/opt/homebrew/opt" ]; then
  LLVM_VERSION=$(ls -d /opt/homebrew/opt/llvm@* 2>/dev/null | sort -V | tail -1)
  if [ -n "$LLVM_VERSION" ] && [ -f "$LLVM_VERSION/bin/clang-tidy" ]; then
    CLANG_TIDY="$LLVM_VERSION/bin/clang-tidy"
  fi
# 5. Check versioned LLVM installations (Intel Mac)
elif [ -d "/usr/local/opt" ]; then
  LLVM_VERSION=$(ls -d /usr/local/opt/llvm@* 2>/dev/null | sort -V | tail -1)
  if [ -n "$LLVM_VERSION" ] && [ -f "$LLVM_VERSION/bin/clang-tidy" ]; then
    CLANG_TIDY="$LLVM_VERSION/bin/clang-tidy"
  fi
fi

# Error if clang-tidy not found
if [ -z "$CLANG_TIDY" ]; then
  echo -e "${RED}Error: clang-tidy not found${NC}" >&2
  echo "" >&2
  echo "clang-tidy is required for static code analysis." >&2
  echo "" >&2
  echo "Installation instructions:" >&2
  echo "" >&2
  echo "  macOS (Homebrew):" >&2
  echo "    brew install llvm@18" >&2
  echo "" >&2
  echo "  Ubuntu/Debian:" >&2
  echo "    sudo apt-get install clang-tidy-18" >&2
  echo "    export PATH=/usr/lib/llvm-18/bin:\$PATH" >&2
  echo "" >&2
  echo "  Red Hat/CentOS:" >&2
  echo "    sudo yum install clang-tools-extra" >&2
  echo "" >&2
  echo "After installation, you may need to add LLVM to your PATH:" >&2
  echo "  export PATH=\"/opt/homebrew/opt/llvm/bin:\$PATH\"  # Apple Silicon" >&2
  echo "  export PATH=\"/usr/local/opt/llvm/bin:\$PATH\"     # Intel Mac" >&2
  echo "" >&2
  exit 1
fi

echo "Using clang-tidy: $CLANG_TIDY"
echo ""

# Check if build directory exists
if [ ! -d "$PROJECT_DIR/build" ]; then
  echo -e "${RED}Error: build directory not found${NC}"
  echo "Please run 'make' first to generate compile_commands.json"
  exit 1
fi

# Check if compile_commands.json exists
if [ ! -f "$PROJECT_DIR/build/compile_commands.json" ]; then
  echo -e "${RED}Error: build/compile_commands.json not found${NC}"
  echo "Please run 'make' first to generate compile_commands.json"
  exit 1
fi

# Create temporary files for output
TEMP_DIR=$(mktemp -d)
trap "rm -rf $TEMP_DIR" EXIT

LOG_FILE="$TEMP_DIR/clang-tidy-full-log.txt"
WARNINGS_FILE="$TEMP_DIR/clang-tidy-warnings.txt"
# Files clang-tidy could not analyze; their missing warnings mean nothing.
FAILED_FILE="$TEMP_DIR/clang-tidy-failed.txt"
: > "$FAILED_FILE"

echo -e "${YELLOW}Running clang-tidy on source files (parallel)...${NC}"
echo ""

# Detect number of CPU cores
if command -v nproc &> /dev/null; then
  JOBS=$(nproc)
elif command -v sysctl &> /dev/null; then
  JOBS=$(sysctl -n hw.ncpu)
else
  JOBS=4  # Default fallback
fi

echo "Using $JOBS parallel jobs"
echo ""

# Check if run-clang-tidy is available (parallel version)
RUN_CLANG_TIDY=""
if command -v run-clang-tidy &> /dev/null; then
  RUN_CLANG_TIDY="run-clang-tidy"
elif [ -f "/opt/homebrew/opt/llvm@18/bin/run-clang-tidy" ]; then
  RUN_CLANG_TIDY="/opt/homebrew/opt/llvm@18/bin/run-clang-tidy"
elif [ -f "/opt/homebrew/opt/llvm/bin/run-clang-tidy" ]; then
  RUN_CLANG_TIDY="/opt/homebrew/opt/llvm/bin/run-clang-tidy"
elif [ -f "/usr/bin/run-clang-tidy" ]; then
  RUN_CLANG_TIDY="/usr/bin/run-clang-tidy"
fi

# Use parallel version if available, otherwise fallback to serial
if [ -n "$RUN_CLANG_TIDY" ] && [ "$DIFF_MODE" = false ]; then
  # Parallel mode only for full checks (run-clang-tidy doesn't support file list well)
  echo "Using parallel run-clang-tidy"
  # Run in parallel with explicit header filter to only check src/
  "$RUN_CLANG_TIDY" \
    -p "$PROJECT_DIR/build" \
    -header-filter="^$PROJECT_DIR/src/.*" \
    -config-file="$PROJECT_DIR/.clang-tidy" \
    -j "$JOBS" \
    "$PROJECT_DIR/src" \
    2>&1 | tee "$LOG_FILE"
  if [ "${PIPESTATUS[0]}" -ne 0 ]; then
    echo "run-clang-tidy (see its output above)" >> "$FAILED_FILE"
  fi

  # Extract warnings from log
  grep -E "^$PROJECT_DIR/src/.*warning:" "$LOG_FILE" > "$WARNINGS_FILE" 2>/dev/null || true
else
  if [ "$DIFF_MODE" = true ]; then
    echo "Using serial execution (diff mode)"
  else
    echo "run-clang-tidy not found, using serial execution"
  fi

  TOTAL_FILES=0
  # Run clang-tidy on each file from FILES_TO_CHECK
  echo "$FILES_TO_CHECK" | while IFS= read -r file; do
    [ -z "$file" ] && continue
    TOTAL_FILES=$((TOTAL_FILES + 1))
    RELATIVE_FILE=${file#$PROJECT_DIR/}
    echo -n "Checking $RELATIVE_FILE... "

    # Run clang-tidy and capture output
    FILE_LOG="$TEMP_DIR/clang-tidy-file-log.txt"
    TIDY_STATUS=0
    "$CLANG_TIDY" -p "$PROJECT_DIR/build" \
      --header-filter="^$PROJECT_DIR/src/.*" \
      --config-file="$PROJECT_DIR/.clang-tidy" \
      "$file" > "$FILE_LOG" 2>&1 || TIDY_STATUS=$?
    cat "$FILE_LOG" >> "$LOG_FILE"
    grep -E "^$PROJECT_DIR/src/.*warning:" "$FILE_LOG" >> "$WARNINGS_FILE" || true
    if [ "$TIDY_STATUS" -ne 0 ]; then
      echo -e "${RED}FAILED (exit $TIDY_STATUS)${NC}"
      grep -E "error:" "$FILE_LOG" || tail -n 20 "$FILE_LOG"
      echo "$RELATIVE_FILE" >> "$FAILED_FILE"
      continue
    fi

    # Count warnings for this file
    # grep -c prints its own 0 when nothing matches.
    FILE_WARNINGS=$(grep -c "$RELATIVE_FILE.*warning:" "$WARNINGS_FILE" || true)

    if [ "$FILE_WARNINGS" = "0" ]; then
      echo -e "${GREEN}OK${NC}"
    else
      echo -e "${YELLOW}$FILE_WARNINGS warning(s)${NC}"
    fi
  done
fi

# Count total files
TOTAL_FILES="$FILE_COUNT"

echo ""
echo "=================================================="

# Count total warnings from project code only
TOTAL_WARNINGS=0
if [ -f "$WARNINGS_FILE" ]; then
  TOTAL_WARNINGS=$(wc -l < "$WARNINGS_FILE" | tr -d ' ')
fi

echo "Total files checked: $TOTAL_FILES"
echo "Total warnings: $TOTAL_WARNINGS"

if [ -s "$FAILED_FILE" ]; then
  echo ""
  echo -e "${RED}clang-tidy could not analyze:${NC}"
  cat "$FAILED_FILE"
  exit 1
fi

if [ "$TOTAL_WARNINGS" -gt 0 ]; then
  echo ""
  echo -e "${YELLOW}Warnings found:${NC}"
  echo ""
  cat "$WARNINGS_FILE"
  echo ""
  echo -e "${YELLOW}⚠️  clang-tidy found $TOTAL_WARNINGS warning(s)${NC}"
  echo -e "${YELLOW}Note: Warnings do not fail the build (informational only)${NC}"
  exit 0  # Warning only, do not fail CI
else
  echo ""
  echo -e "${GREEN}No warnings found! ✓${NC}"
  exit 0
fi
