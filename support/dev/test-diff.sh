#!/bin/bash
# test-diff.sh - Run the fast tests built from the files that git reports as changed
#
# Every fast test runs when a changed file is newer than build/compile_commands.json (written by configuring) or its objects.
#
# Usage:
#   ./support/dev/test-diff.sh [OPTIONS] [COMMIT_RANGE]
#
# Options:
#   -h, --help          Show this help message
#   -d, --dry-run       Show which tests would run without executing
#   -v, --verbose       Show detailed output
#   -a, --all           Run every fast test
#   --staged            Compare staged changes (git diff --cached)
#   --unstaged          Compare unstaged changes (git diff)
#   --committed         Compare last commit (git diff HEAD~1 HEAD) [default]
#
# Examples:
#   ./support/dev/test-diff.sh                    # Test last commit
#   ./support/dev/test-diff.sh --staged           # Test staged changes
#   ./support/dev/test-diff.sh --dry-run          # See which tests would run
#   ./support/dev/test-diff.sh HEAD~3 HEAD        # Test last 3 commits

set -euo pipefail

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Script directory and project root
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
BUILD_DIR="$PROJECT_ROOT/build"
EXCLUDED_LABELS="SLOW|LOAD"

# Options
DRY_RUN=false
VERBOSE=false
RUN_ALL=false
DIFF_MODE="committed"
COMMIT_RANGE=""

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $*" >&2
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $*" >&2
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $*" >&2
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $*" >&2
}

log_verbose() {
    if [[ "$VERBOSE" == true ]]; then
        echo -e "${BLUE}[DEBUG]${NC} $*" >&2
    fi
}

# Show usage
show_help() {
    sed -n '2,/^$/p' "$0" | sed 's/^# \?//'
    exit 0
}

# Parse command line arguments
parse_args() {
    while [[ $# -gt 0 ]]; do
        case $1 in
            -h|--help)
                show_help
                ;;
            -d|--dry-run)
                DRY_RUN=true
                shift
                ;;
            -v|--verbose)
                VERBOSE=true
                shift
                ;;
            -a|--all)
                RUN_ALL=true
                shift
                ;;
            --staged)
                DIFF_MODE="staged"
                shift
                ;;
            --unstaged)
                DIFF_MODE="unstaged"
                shift
                ;;
            --committed)
                DIFF_MODE="committed"
                shift
                ;;
            -*)
                log_error "Unknown option: $1"
                exit 1
                ;;
            *)
                # Assume it's a commit range
                COMMIT_RANGE="$1"
                shift
                if [[ $# -gt 0 && ! "$1" =~ ^- ]]; then
                    COMMIT_RANGE="$COMMIT_RANGE $1"
                    shift
                fi
                DIFF_MODE="range"
                ;;
        esac
    done
}

# Check prerequisites
check_prerequisites() {
    # Check if we're in a git repository
    if ! git rev-parse --git-dir > /dev/null 2>&1; then
        log_error "Not a git repository"
        exit 1
    fi

    # Check if build directory exists
    if [[ ! -d "$BUILD_DIR" ]]; then
        log_error "Build directory not found: $BUILD_DIR"
        log_error "Please run 'cmake -B build' first"
        exit 1
    fi

    # Check if ctest is available
    if ! command -v ctest &> /dev/null; then
        log_error "ctest not found. Please install CMake"
        exit 1
    fi

    if ! command -v python3 &> /dev/null; then
        log_error "python3 not found"
        exit 1
    fi

    # Check if jq is available (for JSON parsing)
    if ! command -v jq &> /dev/null; then
        log_error "jq not found. Please install jq for JSON parsing"
        log_error "  macOS: brew install jq"
        log_error "  Linux: apt-get install jq / yum install jq"
        exit 1
    fi
}

# Get list of changed files
get_changed_files() {
    local files=""

    case "$DIFF_MODE" in
        staged)
            log_verbose "Getting staged changes (git diff --cached --name-only)"
            files=$(git diff --cached --name-only)
            ;;
        unstaged)
            log_verbose "Getting unstaged changes (git diff --name-only)"
            files=$(git diff --name-only)
            ;;
        committed)
            log_verbose "Getting last commit changes (git diff --name-only HEAD~1 HEAD)"
            files=$(git diff --name-only HEAD~1 HEAD 2>/dev/null || echo "")
            if [[ -z "$files" ]]; then
                # Fallback to first commit
                files=$(git diff --name-only $(git rev-list --max-parents=0 HEAD) HEAD 2>/dev/null || echo "")
            fi
            ;;
        range)
            log_verbose "Getting changes in range: $COMMIT_RANGE"
            # A range endpoint this repository cannot resolve means the caller
            # asked about history that is not present -- a shallow clone, or a
            # commit that a force push replaced. That is a broken invocation,
            # not an empty diff, and treating the two alike lets a caller
            # believe every affected test ran when none did. Fail instead.
            for endpoint in $COMMIT_RANGE; do
                if ! git rev-parse --verify -q "${endpoint}^{commit}" > /dev/null; then
                    log_error "Cannot resolve '$endpoint' from the requested range: $COMMIT_RANGE"
                    log_error "The commit is missing from this clone; fetch the history it needs."
                    # `return`, not `exit`: this function runs inside a command
                    # substitution, where exit would only end that subshell.
                    return 2
                fi
            done
            files=$(git diff --name-only $COMMIT_RANGE)
            ;;
    esac

    if [[ -z "$files" ]]; then
        log_warning "No changes detected"
        return 1
    fi

    echo "$files"
}

# Print the test executables the changed files can affect, one per line.
# Returns 1 when every test has to run: on request, or when the build does not say.
find_affected_tests() {
    local -a changed
    local names status=0

    [[ "$RUN_ALL" == true ]] && return 1

    while IFS= read -r file; do
        changed+=("$file")
    done <<< "$1"
    names=$(cd "$BUILD_DIR" && ctest --show-only=json-v1 |
        python3 "$SCRIPT_DIR/affected_tests.py" "$BUILD_DIR" "${changed[@]}") || status=$?
    case $status in
        0) echo "$names" ;;
        3) return 1 ;;
        *) return 2 ;;
    esac
}

# List the build's tests as "<index> <executable>".
# Indexes count within the fast tier, which is how ctest reads -I next to -LE.
list_fast_tests() {
    (cd "$BUILD_DIR" && ctest --show-only=json-v1 --label-exclude "$EXCLUDED_LABELS") |
        jq -r '.tests | to_entries[] | select(.value.command)
               | "\(.key + 1) \(.value.command[0] | split("/") | last)"'
}

# Run the fast tests of the named executables, or all of them for an empty list
run_tests() {
    local test_list="$1"
    local ctest_args=(--label-exclude "$EXCLUDED_LABELS")

    if [[ -z "$test_list" ]]; then
        log_info "Running ALL tests..."
    else
        log_info "Running filtered tests..."
        local fast_tests indexes
        fast_tests=$(list_fast_tests)
        indexes=$(awk 'NR == FNR { wanted[$1]; next } $2 in wanted { printf ",%s", $1 }' \
            <(echo "$test_list") <(echo "$fast_tests"))
        if [[ -z "$indexes" ]]; then
            log_warning "The affected executables hold only $EXCLUDED_LABELS tests, which this script leaves out"
            return 0
        fi
        ctest_args+=(-I "0,0,0$indexes")
    fi

    if [[ "$DRY_RUN" == true ]]; then
        ctest_args+=(--show-only)
    else
        ctest_args+=(--output-on-failure)
    fi
    (cd "$BUILD_DIR" && ctest --no-tests=error "${ctest_args[@]}")
}

# Main execution
main() {
    parse_args "$@"

    log_info "Test Diff Runner - Running tests for changed files"
    log_info "=================================================="

    check_prerequisites

    # Get changed files. An empty diff means there is genuinely nothing to run,
    # while an unresolvable range means we were asked about history this clone
    # does not have -- the two must not share an exit code.
    local changed_files
    local diff_status=0
    changed_files=$(get_changed_files) || diff_status=$?
    if [[ $diff_status -eq 2 ]]; then
        exit 2
    fi
    if [[ $diff_status -ne 0 ]]; then
        log_warning "No tests to run"
        exit 0
    fi

    log_info "Changed files (mode: $DIFF_MODE):"
    echo "$changed_files" | sed 's/^/  - /' >&2
    echo "" >&2

    local affected_tests
    local select_status=0
    affected_tests=$(find_affected_tests "$changed_files") || select_status=$?
    if [[ $select_status -eq 1 ]]; then
        log_warning "Running every fast test"
        affected_tests=""
    elif [[ $select_status -ne 0 ]]; then
        log_error "Cannot select the affected tests"
        exit 2
    elif [[ -z "$affected_tests" ]]; then
        log_warning "No test executable is affected"
        exit 0
    else
        log_info "Affected test executables:"
        echo "$affected_tests" | sed 's/^/  - /' >&2
    fi

    local exit_code=0
    run_tests "$affected_tests" || exit_code=$?

    if [[ $exit_code -eq 0 ]]; then
        log_success "All tests passed!"
    else
        log_error "Some tests failed"
    fi

    exit $exit_code
}

main "$@"
