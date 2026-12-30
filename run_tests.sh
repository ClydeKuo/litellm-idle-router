#!/usr/bin/env bash
# One command: unit tests + end-to-end acceptance tests (real LiteLLM proxy, fake cards, local Redis).
set -euo pipefail
cd "$(dirname "$0")"
PY="${IDLE_ROUTER_PYTHON:-.venv/bin/python}"

if [ ! -x "$PY" ]; then
  echo "Python not found at $PY. Create .venv (python3 -m venv .venv && .venv/bin/pip install 'litellm[proxy]==1.113.3') or set IDLE_ROUTER_PYTHON." >&2
  exit 2
fi
for bin in redis-server redis-cli; do
  command -v "$bin" >/dev/null || { echo "$bin not found on PATH (needed by the e2e tests)" >&2; exit 2; }
done
VERSION="$("$PY" -c 'import importlib.metadata as m; print(m.version("litellm"))')"
if [ "$VERSION" != "1.113.3" ]; then
  echo "litellm $VERSION found; these tests are for litellm 1.113.3" >&2
  exit 2
fi
[ -x "$(dirname "$PY")/litellm" ] || { echo "litellm CLI not found next to $PY (install litellm[proxy])" >&2; exit 2; }

echo "== unit tests =="
"$PY" -m unittest discover -s tests/unit -t . "$@"
echo "== end-to-end acceptance tests (litellm $VERSION) =="
"$PY" -m unittest tests.e2e.test_acceptance -v "$@"
