#!/usr/bin/env bash
# Runs the full test suite under ASan, UBSan and TSan in separate build
# directories. Any sanitizer report fails the corresponding ctest run
# (UBSan aborts via -fno-sanitize-recover=all; ASan/TSan exit non-zero).
#
# Usage:  scripts/sanitize_check.sh [asan|ubsan|tsan]   (default: all three)
set -euo pipefail

cd "$(dirname "$0")/.."

sanitizers=("$@")
if [ ${#sanitizers[@]} -eq 0 ]; then
    sanitizers=(asan ubsan tsan)
fi

for san in "${sanitizers[@]}"; do
    build_dir="build-${san}"
    echo "=== ${san}: configure -> ${build_dir} ==="
    # PRE_TEST defers gtest discovery from build time to ctest time, so a
    # build finishes even where a sanitizer runtime cannot start (e.g.
    # TSan on WSL2 kernels that fail with "unexpected memory mapping").
    cmake -S . -B "${build_dir}" \
        -DCMAKE_BUILD_TYPE=Debug \
        -DCMAKE_GTEST_DISCOVER_TESTS_DISCOVERY_MODE=PRE_TEST \
        -DSTREAMGATEWAY_SANITIZER="${san}"

    echo "=== ${san}: build ==="
    cmake --build "${build_dir}" -j "$(nproc)"

    echo "=== ${san}: test ==="
    # LSan is on by default under ASan; keep it explicit.
    (cd "${build_dir}" && ASAN_OPTIONS=detect_leaks=1 ctest --output-on-failure)

    echo "=== ${san}: OK ==="
done

echo "All requested sanitizer builds passed."
