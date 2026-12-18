#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PYTHON_BIN="${PYTHON_BIN:-python3}"
VENV_DIR="${VENV_DIR:-.venv}"
RECREATE=false

for arg in "$@"; do
  case "$arg" in
    --recreate)
      RECREATE=true
      ;;
    -h|--help)
      echo "Usage: bash setup.sh [--recreate]"
      echo "  --recreate   Remove and recreate the existing virtual environment"
      echo "Env vars:"
      echo "  PYTHON_BIN   Python executable to use (default: python3)"
      echo "  VENV_DIR     Virtual environment directory (default: .venv)"
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

echo "==> Checking Python environment..."
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  if command -v apt-get >/dev/null 2>&1; then
    echo "Python not found. Installing python3, python3-venv, python3-pip via apt-get..."
    sudo apt-get update
    sudo apt-get install -y python3 python3-venv python3-pip
    PYTHON_BIN="python3"
  else
    echo "Error: '$PYTHON_BIN' not found and apt-get is unavailable. Please install Python 3.10+ first." >&2
    exit 1
  fi
fi

"$PYTHON_BIN" --version

if [ "$RECREATE" = true ] && [ -d "$VENV_DIR" ]; then
  echo "==> Removing existing virtual environment: $VENV_DIR"
  rm -rf "$VENV_DIR"
fi

# After a Codespaces rebuild, an existing .venv may point to a missing Python binary.
if [ -d "$VENV_DIR" ]; then
  if [ ! -x "$VENV_DIR/bin/python" ] || ! "$VENV_DIR/bin/python" -c "import sys" >/dev/null 2>&1; then
    echo "==> Existing $VENV_DIR appears broken (likely due to container rebuild). Recreating..."
    rm -rf "$VENV_DIR"
  fi
fi

if [ ! -d "$VENV_DIR" ]; then
  echo "==> Creating virtual environment at $VENV_DIR..."
  if ! "$PYTHON_BIN" -m venv "$VENV_DIR"; then
    if command -v apt-get >/dev/null 2>&1; then
      echo "Failed to create venv; installing python3-venv and retrying..."
      rm -rf "$VENV_DIR"
      sudo apt-get update
      sudo apt-get install -y python3-venv python3-pip
      "$PYTHON_BIN" -m venv "$VENV_DIR"
    else
      echo "Error: Failed to create virtual environment." >&2
      exit 1
    fi
  fi
else
  echo "==> Reusing existing virtual environment at $VENV_DIR"
fi

VENV_PYTHON="$VENV_DIR/bin/python"

echo "==> Upgrading pip..."
"$VENV_PYTHON" -m pip install --upgrade pip

echo "==> Installing dependencies from requirements.txt..."
"$VENV_PYTHON" -m pip install -r "$SCRIPT_DIR/requirements.txt"

echo "==> Verifying installed packages..."
"$VENV_PYTHON" -c "
import sys, sqlite3
import fastapi, uvicorn, aiosqlite, openai, dotenv
from openai import AsyncOpenAI
print(f'Python:    {sys.version.split()[0]} ({sys.executable})')
print(f'sqlite3:   {sqlite3.sqlite_version}')
print(f'fastapi:   {fastapi.__version__}')
print(f'uvicorn:   {uvicorn.__version__}')
print(f'aiosqlite: {aiosqlite.__version__}')
print(f'openai:    {openai.__version__} (AsyncOpenAI ready: {AsyncOpenAI is not None})')
"

echo ""
echo "Done! Activate the environment with:"
echo "  source $VENV_DIR/bin/activate"
