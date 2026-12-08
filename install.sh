#!/bin/bash
set -e

# Default to no extras
EXTRAS=""
DEV_MODE=false

# Check if an argument was provided
if [ $# -gt 0 ]; then
  # Validate the argument
  if [ "$1" = "dev" ] || [ "$1" = "aws" ] || [ "$1" = "gcp" ] || [ "$1" = "k8s" ]; then
    EXTRAS="[$1]"
    echo "Installing buildstockbatch with $1 extras..."

    # Set dev mode flag if dev option is selected
    if [ "$1" = "dev" ]; then
      DEV_MODE=true
    fi
  else
    echo "Error: Invalid argument. Use 'dev', 'aws', 'gcp', or 'k8s'."
    exit 1
  fi
else
  echo "Installing buildstockbatch without extras..."
fi

# Install buildstockbatch from the current directory with optional extras
pip install -e .$EXTRAS

# Install pre-commit hooks if in dev mode
if [ "$DEV_MODE" = true ]; then
  echo "Setting up pre-commit hooks for development..."
  pre-commit install
fi

echo "Checking for existing ResStock repository..."

# RESSTOCK_PATH can be overridden via environment variable; defaults to ../resstock
RESSTOCK_PATH="${RESSTOCK_PATH:-../resstock}"
INSTALL_POSTPROCESSING=false

# Function to check if a path has a valid postprocessing folder
check_postprocessing() {
  local path=$1
  # resstockpostproc only: a ComStock checkout also has postprocessing/ (comstockpostproc), which must not be installed.
  if [ -d "$path/postprocessing/resstockpostproc" ]; then
    RESSTOCK_PATH="$path"
    INSTALL_POSTPROCESSING=true
    return 0
  fi
  return 1
}

# Check default location
if check_postprocessing "$RESSTOCK_PATH"; then
  echo "Found existing ResStock folder with postprocessing at $RESSTOCK_PATH"
else
  if [ -d "$RESSTOCK_PATH" ]; then
    echo "WARNING: Found ResStock folder at $RESSTOCK_PATH but it has no postprocessing/resstockpostproc folder. Skipping postprocessing installation."
  else
    echo "ResStock folder not found at $RESSTOCK_PATH. Skipping postprocessing installation."
  fi
fi

# Install postprocessing if a valid path was found
if [ "$INSTALL_POSTPROCESSING" = true ]; then
  echo "Installing ResStock postprocessing module from $RESSTOCK_PATH/postprocessing..."
  pip install --no-cache-dir "$RESSTOCK_PATH/postprocessing"
fi

echo "Installation complete!"
