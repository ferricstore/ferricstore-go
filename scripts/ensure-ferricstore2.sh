#!/usr/bin/env bash
set -euo pipefail

version="v0.2.17"

if [[ -n "${FERRICSTORE_BINARY:-}" ]]; then
  if [[ -x "$FERRICSTORE_BINARY" ]]; then
    printf '%s\n' "$FERRICSTORE_BINARY"
    exit 0
  fi
  echo "FERRICSTORE_BINARY is not executable: $FERRICSTORE_BINARY" >&2
  exit 1
fi

os="$(uname -s)"
arch="$(uname -m)"
case "${os}:${arch}" in
  Linux:x86_64|Linux:amd64)
    platform="linux-x64"
    expected_sha256="44d339b9c078e80094b7c913dd74d457ba94ef4b19f0607218b28d474d3351b0"
    ;;
  Linux:aarch64|Linux:arm64)
    platform="linux-arm64"
    expected_sha256="ff10e8c7c29c35ff45ce2760dbe4ab33f70991533d6970c02f02119c80bce3fb"
    ;;
  Darwin:arm64|Darwin:aarch64)
    platform="darwin-arm64"
    expected_sha256="9aa4dda45d706ce1f0cf7cc487d08b529b9eb5017b1b521f6f2a144377789746"
    ;;
  Darwin:x86_64|Darwin:amd64)
    platform="darwin-x64"
    expected_sha256="82923f77740c5f6aa7a13191b7559825867390bcb6ce4857880547914438bf72"
    ;;
  *)
    echo "unsupported host platform for ferricstore2 ${version}: ${os}/${arch}" >&2
    exit 1
    ;;
esac

cache_root="${FERRICSTORE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferricstore2}"
cache_dir="${cache_root}/${version}/${platform}"
bin_path="${cache_dir}/ferricstore2"
stamp_path="${cache_dir}/.sha256"

if [[ -x "$bin_path" && -f "$stamp_path" ]] && [[ "$(cat "$stamp_path")" == "$expected_sha256" ]]; then
  printf '%s\n' "$bin_path"
  exit 0
fi

for cmd in curl tar; do
  command -v "$cmd" >/dev/null 2>&1 || {
    echo "$cmd is required to download ferricstore2" >&2
    exit 1
  }
done

sha256_file() {
  local target="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$target" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$target" | awk '{print $1}'
  else
    echo "sha256sum or shasum is required to verify ferricstore2" >&2
    return 1
  fi
}

mkdir -p "$cache_dir"
tmp_dir="$(mktemp -d "${cache_dir}/.download.XXXXXX")"
cleanup() {
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

archive_name="ferricstore2-${version}-${platform}.tar.gz"
url="https://github.com/ferricstore/ferricstore2/releases/download/${version}/${archive_name}"
archive_path="${tmp_dir}/${archive_name}"

echo "downloading ferricstore2 ${version} (${platform})..." >&2
curl -fsSL --retry 3 --retry-delay 2 -o "$archive_path" "$url"

actual_sha256="$(sha256_file "$archive_path")"
if [[ "$actual_sha256" != "$expected_sha256" ]]; then
  echo "SHA-256 mismatch for ${archive_name}: got ${actual_sha256}, expected ${expected_sha256}" >&2
  exit 1
fi

mkdir -p "${tmp_dir}/extract"
tar -xzf "$archive_path" -C "${tmp_dir}/extract"
extracted_bin="$(find "${tmp_dir}/extract" -type f -name ferricstore2 | head -n 1)"
if [[ -z "$extracted_bin" ]]; then
  echo "ferricstore2 binary not found in ${archive_name}" >&2
  exit 1
fi

chmod 0755 "$extracted_bin"
mv -f "$extracted_bin" "$bin_path"
printf '%s\n' "$expected_sha256" >"$stamp_path"
printf '%s\n' "$bin_path"
