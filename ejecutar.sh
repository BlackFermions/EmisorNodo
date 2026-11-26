#!/usr/bin/env bash
# Inicia el emisor a mano (el servicio usa este mismo archivo).
#   bash ejecutar.sh               con emisor.toml
#   bash ejecutar.sh --comprobar   revisa configuración y certificados, y sale
set -euo pipefail
cd "$(dirname "$0")"
if [[ ! -x .venv/bin/python ]]; then
    echo "Falta el entorno .venv: ejecuta primero 'bash instalar.sh'." >&2
    exit 1
fi
export PYTHONUNBUFFERED=1
exec .venv/bin/python emisor.py "$@"
