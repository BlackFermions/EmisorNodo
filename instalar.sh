#!/usr/bin/env bash
# Instalador del emisor del nodo (Raspberry Pi OS de 64 bits u otro Linux).
# Se puede volver a ejecutar sin problema: no toca emisor.toml ni los certificados.
#
# Uso (desde la carpeta EmisorNodo):
#   bash instalar.sh --nodo piloto-02                 solo instalar
#   bash instalar.sh --nodo piloto-02 --servicio      + arranque automático
#
# Opciones:
#   --nodo ID      ID del nodo (= nombre del certificado); se escribe en emisor.toml
#   --servicio     instala y habilita el servicio systemd "camdetector-emisor"
#   --sin-apt      no instala paquetes del sistema
set -euo pipefail

RAIZ="$(cd "$(dirname "$0")" && pwd)"
cd "$RAIZ"

NODO=""
SERVICIO=0
CON_APT=1
while [[ $# -gt 0 ]]; do
    case "$1" in
        --nodo) NODO="${2:?falta el ID después de --nodo}"; shift ;;
        --servicio) SERVICIO=1 ;;
        --sin-apt) CON_APT=0 ;;
        -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
        *) echo "Opción desconocida: $1 (ver --help)" >&2; exit 2 ;;
    esac
    shift
done
if [[ -n "$NODO" && ! "$NODO" =~ ^[A-Za-z0-9._-]+$ ]]; then
    echo "ID de nodo no válido: '$NODO' (solo letras, números, punto, guion y guion bajo)." >&2
    exit 2
fi

paso() { echo; echo "==> $*"; }
aviso() { echo "AVISO: $*" >&2; }

# --- 1. Equipo -----------------------------------------------------------------
paso "Comprobando el equipo"
if ! command -v python3 >/dev/null; then
    echo "No se encontró python3." >&2
    exit 1
fi
if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    echo "Hace falta Python 3.11 o superior (hay $(python3 --version))." >&2
    exit 1
fi
echo "$(python3 --version) en $(uname -m)"

if [[ $CON_APT -eq 1 ]] && command -v apt-get >/dev/null && ! python3 -c 'import ensurepip' 2>/dev/null; then
    paso "Paquetes del sistema (pide la contraseña de sudo)"
    sudo apt-get update
    sudo apt-get install -y python3-venv
fi

# --- 2. Entorno de Python ------------------------------------------------------------
paso "Entorno de Python (.venv)"
[[ -x .venv/bin/python ]] || python3 -m venv .venv
.venv/bin/python -m pip install --quiet --upgrade pip
.venv/bin/python -m pip install --quiet -r requirements.txt
echo "paho-mqtt instalado."

# --- 3. Configuración y certificados --------------------------------------------------
paso "Configuración"
mkdir -p logs certs
if [[ ! -f emisor.toml ]]; then
    cp emisor.example.toml emisor.toml
    echo "Se creó emisor.toml."
fi
if [[ -n "$NODO" ]]; then
    sed -i -E "s|^id = \".*\"|id = \"$NODO\"|" emisor.toml
    echo "ID del nodo: $NODO"
fi
chmod 700 certs
[[ -f certs/nodo.key ]] && chmod 600 certs/nodo.key

paso "Comprobación"
CONFIG_OK=1
bash ejecutar.sh --comprobar || CONFIG_OK=0

# Conexión al broker (solo TCP: no prueba los certificados).
.venv/bin/python - <<'PY' || true
import socket
from emisor import load_config, CONFIG_FILE
central = load_config(CONFIG_FILE)["central"]
try:
    socket.create_connection((central["broker"], int(central["puerto"])), timeout=5).close()
    print(f"OK: el puerto {central['puerto']} de {central['broker']} responde.")
except OSError as error:
    print(f"AVISO: no se pudo abrir {central['broker']}:{central['puerto']} ({error}). "
          "Revisa internet, el DNS o que la central esté encendida.")
PY

# --- 4. Servicio ---------------------------------------------------------------------
if [[ $SERVICIO -eq 1 ]]; then
    paso "Servicio systemd 'camdetector-emisor'"
    USUARIO="$(id -un)"
    sed -e "s|@USUARIO@|$USUARIO|g" -e "s|@RAIZ@|$RAIZ|g" emisor.service \
        | sudo tee /etc/systemd/system/camdetector-emisor.service >/dev/null
    sudo systemctl daemon-reload
    sudo systemctl enable camdetector-emisor
    if [[ $CONFIG_OK -eq 1 ]]; then
        sudo systemctl restart camdetector-emisor
        echo "Servicio iniciado. Estado: sudo systemctl status camdetector-emisor"
    else
        echo "Servicio habilitado, pero NO iniciado: corrige lo indicado arriba y luego:"
        echo "  sudo systemctl start camdetector-emisor"
    fi
fi

paso "Instalación terminada"
echo "Comprobar:  bash ejecutar.sh --comprobar"
echo "Registro:   tail -f logs/emisor.log"
exit 0
