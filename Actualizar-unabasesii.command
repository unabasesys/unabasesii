#!/bin/bash
# Actualiza unabasesii en el servidor LinuxUB01 (AWS EC2) desde macOS.
# Doble clic en Finder, o desde la terminal con --check / --no-tail / --help.
#
# Equivalente de Actualizar-unabasesii.bat (Windows): misma configuracion
# (unabasesii-deploy.json), mismo script remoto (unabasesii-deploy/remote.py)
# y mismo contrato de ejecucion. Lo unico propio de macOS es el transporte.

set -uo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG="$DIR/unabasesii-deploy.json"
REMOTE_SCRIPT="$DIR/unabasesii-deploy/remote.py"
LOCAL_ENV="$DIR/.env"
INTERACTIVO=0
[ "$#" -eq 0 ] && INTERACTIVO=1

uso() {
  echo "Uso: Actualizar-unabasesii.command [--check | --no-tail]"
  echo "Sin argumentos: actualiza, copia el .env local, reinicia y muestra logs."
  echo "--check: diagnostico sin cambios ni reinicio."
  echo "--no-tail: actualiza y reinicia sin dejar los logs abiertos."
}

terminar() {
  local codigo="$1"
  if [ "$INTERACTIVO" = "1" ]; then
    echo
    if [ "$codigo" = "0" ]; then echo "Operacion terminada."
    else echo "Operacion con errores. Revise el mensaje anterior."; fi
    read -n 1 -s -r -p "Presione una tecla para salir..."
    echo
  fi
  exit "$codigo"
}

MODE="--deploy"
case "${1:-}" in
  "") ;;
  --check|--no-tail) MODE="$1" ;;
  --help|-h) uso; exit 0 ;;
  *) uso; exit 2 ;;
esac
if [ "$#" -gt 1 ]; then uso; exit 2; fi

# ── Python local: solo arma el payload, no se ejecuta nada remoto con el ──
PY=""
for candidato in python3 /opt/homebrew/bin/python3 /usr/bin/python3; do
  if command -v "$candidato" >/dev/null 2>&1; then PY="$candidato"; break; fi
done
if [ -z "$PY" ]; then
  echo "ERROR: no encuentro python3 en esta Mac (se usa solo para leer el JSON)."
  terminar 1
fi

for archivo in "$CONFIG" "$REMOTE_SCRIPT"; do
  if [ ! -f "$archivo" ]; then
    echo "ERROR: falta $archivo"
    echo "       Mantenga este .command junto a unabasesii-deploy.json y la carpeta unabasesii-deploy."
    terminar 1
  fi
done

# Lee y valida la configuracion con el mismo criterio que deploy.ps1.
CONFIG_DATA="$("$PY" - "$CONFIG" <<'PYEOF'
import json, re, sys, base64
ruta = sys.argv[1]
with open(ruta, encoding="utf-8-sig") as fh:
    cfg = json.load(fh)
if not re.fullmatch(r"[a-zA-Z0-9.-]+", str(cfg.get("HostName", ""))):
    raise SystemExit("HostName invalido en unabasesii-deploy.json.")
if not re.fullmatch(r"[a-zA-Z0-9_-]+", str(cfg.get("User", ""))):
    raise SystemExit("User invalido en unabasesii-deploy.json.")
print(cfg["HostName"])
print(cfg["User"])
print(int(cfg.get("SshPort", 22)))
print(cfg.get("KeyPath", ""))
print(base64.b64encode(json.dumps(cfg, separators=(",", ":")).encode("utf-8")).decode("ascii"))
PYEOF
)" || { echo "ERROR: $CONFIG_DATA"; terminar 1; }

HOSTNAME_REMOTO="$(sed -n '1p' <<<"$CONFIG_DATA")"
USUARIO="$(sed -n '2p' <<<"$CONFIG_DATA")"
PUERTO="$(sed -n '3p' <<<"$CONFIG_DATA")"
KEY_CONFIG="$(sed -n '4p' <<<"$CONFIG_DATA")"
PAYLOAD="$(sed -n '5p' <<<"$CONFIG_DATA")"

# ── Llave SSH ────────────────────────────────────────────────────────────
# KeyPath del JSON esta escrito para la carpeta de Windows. En la Mac la
# llave vive junto al repo, asi que se prueban las ubicaciones habituales
# sin tocar el JSON, que es compartido con el .bat.
KEY=""
for candidata in "${UNABASESII_KEY:-}" "$DIR/$KEY_CONFIG" "$DIR/LinuxUB01.pem" "$DIR/../LinuxUB01.pem" "$DIR/../../LinuxUB01.pem"; do
  [ -n "$candidata" ] || continue
  if [ -f "$candidata" ]; then KEY="$(cd "$(dirname "$candidata")" && pwd)/$(basename "$candidata")"; break; fi
done
if [ -z "$KEY" ]; then
  echo "ERROR: no encuentro LinuxUB01.pem."
  echo "       Pongala junto a este .command o en la carpeta que lo contiene,"
  echo "       o exporte UNABASESII_KEY=/ruta/a/LinuxUB01.pem"
  terminar 1
fi
PERMS="$(stat -f "%A" "$KEY")"
if [ "$PERMS" != "600" ] && [ "$PERMS" != "400" ]; then
  echo "Ajustando permisos de la llave a 600..."
  chmod 600 "$KEY" || { echo "ERROR: no pude ajustar permisos de $KEY"; terminar 1; }
fi

# ── .env local ───────────────────────────────────────────────────────────
# Solo se copia si existe y tiene contenido. Sin el, el servidor conserva su
# propio .env: no se manda uno vacio ni se borra. Viaja por el canal cifrado
# de SSH, nunca como argumento del proceso.
ENV_PREFIJO=""
if [ "$MODE" != "--check" ]; then
  HAY_ENV=0
  if [ -f "$LOCAL_ENV" ]; then
    if [ -s "$LOCAL_ENV" ] && grep -q '[^[:space:]]' "$LOCAL_ENV"; then
      HAY_ENV=1
    else
      echo "AVISO: $LOCAL_ENV existe pero esta vacio: se ignora."
      echo "       El .env del servidor queda como esta."
    fi
  fi
  if [ "$HAY_ENV" = "1" ]; then
    ENV_B64="$("$PY" -c 'import base64,sys;sys.stdout.write(base64.b64encode(open(sys.argv[1],"rb").read()).decode())' "$LOCAL_ENV")" \
      || { echo "ERROR: no pude leer $LOCAL_ENV"; terminar 1; }
    ENV_PREFIJO="ENV_CONTENT_B64 = '$ENV_B64'"
    echo "Se copiara el .env local completo, con respaldo del .env remoto."
  else
    echo "Sin .env local: se actualiza el codigo y se reinicia; el .env del servidor no se toca."
    echo "Si alguna vez quiere administrarlo desde aca, traiga primero el remoto con:"
    echo
    echo "  scp -i \"$KEY\" $USUARIO@$HOSTNAME_REMOTO:~/unabasesii/.env \"$LOCAL_ENV\""
    echo
  fi
fi

echo "Conectando a $USUARIO@$HOSTNAME_REMOTO..."
{
  [ -n "$ENV_PREFIJO" ] && printf '%s\n' "$ENV_PREFIJO"
  cat "$REMOTE_SCRIPT"
} | ssh -T -i "$KEY" -p "$PUERTO" \
      -o BatchMode=yes -o StrictHostKeyChecking=yes \
      -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=3 \
      "$USUARIO@$HOSTNAME_REMOTO" "python3 - $MODE $PAYLOAD"
CODIGO=$?

if [ "$CODIGO" = "255" ]; then
  echo
  echo "La conexion SSH fallo. Si el servidor no esta en known_hosts, abra una vez"
  echo "connect-LinuxUB01.command y acepte la huella; despues vuelva a ejecutar este."
fi
terminar "$CODIGO"
