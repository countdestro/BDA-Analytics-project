#!/usr/bin/env bash
set -euo pipefail

VERSION="3.5.0"
BASE_URL="https://downloads.apache.org/hadoop/common/hadoop-${VERSION}"
ARCHIVE="hadoop-${VERSION}.tar.gz"
DOWNLOADS="${HOME}/Downloads/hadoop"
INSTALL_ROOT="${HOME}/opt"

if ! command -v java >/dev/null 2>&1; then
  echo "Java is missing. Install it with: sudo apt-get install openjdk-17-jdk-headless"
  exit 1
fi
if ! java -version 2>&1 | grep -Eq 'version \"(17|21)'; then
  echo "Hadoop 3.5.0 requires Java 17 or later; Java 17 is recommended for the NameNode/DataNode."
  exit 1
fi
if [[ "$(uname -m)" != "x86_64" ]]; then
  echo "This setup downloads the x86_64 Hadoop binary; use the matching Apache build for $(uname -m)."
  exit 1
fi

mkdir -p "$DOWNLOADS" "$INSTALL_ROOT"
if [[ ! -f "$DOWNLOADS/$ARCHIVE" ]]; then
  curl --fail --location --retry 3 "$BASE_URL/$ARCHIVE" --output "$DOWNLOADS/$ARCHIVE"
fi
curl --fail --location --retry 3 "$BASE_URL/$ARCHIVE.sha512" --output "$DOWNLOADS/$ARCHIVE.sha512"
(cd "$DOWNLOADS" && sha512sum --check "$ARCHIVE.sha512")
if [[ ! -d "$INSTALL_ROOT/hadoop-${VERSION}" ]]; then
  tar -xzf "$DOWNLOADS/$ARCHIVE" -C "$INSTALL_ROOT"
fi

if [[ ! -x "${HOME}/.venvs/bda/bin/python" ]]; then
  mkdir -p "${HOME}/.venvs"
  python3 -m venv "${HOME}/.venvs/bda"
fi
"${HOME}/.venvs/bda/bin/pip" install "pyspark==4.3.0"

echo "Hadoop installed at ${INSTALL_ROOT}/hadoop-${VERSION}"
echo "Python environment ready at ${HOME}/.venvs/bda"
