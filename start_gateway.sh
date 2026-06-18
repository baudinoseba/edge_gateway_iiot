#!/usr/bin/env bash
# Arranque del edge gateway en Linux (p. ej. Raspberry Pi).
# Tras clonar/copiar el proyecto: chmod +x start_gateway.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if [[ -f ".venv/bin/activate" ]]; then
  # shellcheck source=/dev/null
  source ".venv/bin/activate"
elif [[ -f ".venv_edge/bin/activate" ]]; then
  # shellcheck source=/dev/null
  source ".venv_edge/bin/activate"
else
  echo "No se encontró .venv/bin/activate ni .venv_edge/bin/activate (python3 -m venv .venv && pip install -r requirements.txt)." >&2
  exit 1
fi

if [[ -f ".env" ]]; then
  set -a
  # shellcheck source=/dev/null
  source "./.env"
  set +a
fi

exec python3 gateway_main.py
