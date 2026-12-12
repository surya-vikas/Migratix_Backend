#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
    printf 'Usage: bash tools/demo/bootstrap.sh NEW_RUNTIME_DIRECTORY\n' >&2
    exit 2
fi

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
runtime="$(realpath -m -- "$1")"
asset_cache="$(realpath -m -- "${ETL_DEMO_ASSET_CACHE:-$HOME/.cache/etl-demo-assets}")"
[[ "$(uname -s):$(uname -m)" == "Linux:x86_64" ]] || {
    printf 'Use the supported x86_64 Ubuntu WSL environment.\n' >&2
    exit 2
}
python3 -c 'import sys, venv; raise SystemExit(0 if sys.version_info[:2] == (3, 14) else "Use Ubuntu Python 3.14.")'
mkdir -p -- "$(dirname -- "$runtime")" "$asset_cache"
mkdir -m 700 -- "$runtime"

check_digest() {
    local path="$1" expected="$2" actual
    actual="$(sha256sum < "$path")"
    [[ "${actual%% *}" == "$expected" ]]
}

fetch_asset() {
    local name="$1" url="$2" expected="$3" target temporary
    target="$asset_cache/$name"
    if [[ ! -f "$target" ]]; then
        temporary="$(mktemp -- "$asset_cache/.download.XXXXXXXX")"
        if ! curl --fail --silent --show-error --location --retry 3 --connect-timeout 20 -o "$temporary" "$url" ||
           ! check_digest "$temporary" "$expected"; then
            rm -f -- "$temporary"
            printf 'Download or SHA-256 check failed for %s.\n' "$name" >&2
            return 1
        fi
        mv -n -- "$temporary" "$target"
        rm -f -- "$temporary"
    fi
    if ! check_digest "$target" "$expected"; then
        printf 'SHA-256 mismatch in cache for %s. Use a fresh asset cache.\n' "$name" >&2
        return 1
    fi
}

java_name='OpenJDK17U-jre_x64_linux_hotspot_17.0.21.1_2.tar.gz'
pip_name='pip-26.3-py3-none-any.whl'
fetch_asset "$java_name" \
    "https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.21.1%2B2/$java_name" \
    '5a092a0bc21de4c3d855480edd7945be9cfe157b38cdb84dac280511893bb009'
fetch_asset "$pip_name" \
    "https://files.pythonhosted.org/packages/07/25/ee8c38ae72d66b844ce8eb9711ba905dba21ca1a8a0c960057c41cd23337/$pip_name" \
    'f3b60b20ffaadd4415ed7957212a38ac63fa4c5fa375bd0f4a797777940fad13'

mkdir -- "$runtime/java17"
tar -xzf "$asset_cache/$java_name" --no-same-owner --strip-components=1 -C "$runtime/java17"
python3 -m venv --without-pip "$runtime/venv"
python="$runtime/venv/bin/python"
"$python" -I -c 'import runpy, sys; sys.path.insert(0, sys.argv.pop(1)); runpy.run_module("pip", run_name="__main__")' \
    "$asset_cache/$pip_name" --disable-pip-version-check install --no-index "$asset_cache/$pip_name"

requirements=()
if [[ -f "$asset_cache/pyspark-4.1.1.tar.gz" ]]; then
    check_digest "$asset_cache/pyspark-4.1.1.tar.gz" '77f78984aa84fbe865c717dd37b49913b4e5c97d76ef6824f932f1aefa6621ec' || {
        printf 'The cached PySpark archive failed its SHA-256 check.\n' >&2
        exit 1
    }
    requirements+=("$asset_cache/pyspark-4.1.1.tar.gz")
fi
"$python" -m pip --disable-pip-version-check install \
    --constraint "$project_dir/benchmark/results/reference/installed-python.txt" \
    -r "$project_dir/requirements.txt" "${requirements[@]}"
"$python" -m pip check
"$python" --version
"$runtime/java17/bin/java" -version
printf 'Fresh demo runtime ready at %s\n' "$runtime"
