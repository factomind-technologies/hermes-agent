#!/bin/bash
set -euo pipefail

# pm2 doesn't start you in $HOME, so use an absolute path.
cd "$HOME/.hermes/hermes-agent"

# If you chose a separate data home, set it here before activating:
# export HERMES_HOME="$HOME/hermes-dev-data"
# export HERMES_RUNTIME_DIR="$HERMES_HOME/tools"

source ./activate

# exec turns this script into the gateway process itself,
# so pm2's signals and the exit code go straight to Hermes.
exec python hermes gateway run --external-supervisor
