#!/bin/sh
# Escritorio virtual + acceso por navegador, y despues el FO.
set -e
: "${CENTRAL_HOST:?Define CENTRAL_HOST}"
: "${CENTRAL_PORT:?Define CENTRAL_PORT}"

export DISPLAY=:99
Xvfb :99 -screen 0 1000x650x24 -nolisten tcp &
i=0
while [ ! -e /tmp/.X11-unix/X99 ] && [ "$i" -lt 50 ]; do i=$((i + 1)); sleep 0.1; done

# VNC solo escucha dentro del contenedor; el navegador entra por noVNC (puerto 6080)
x11vnc -display :99 -forever -shared -nopw -localhost -quiet &
websockify --web=/usr/share/novnc 6080 localhost:5900 &

echo "FO listo. Abre http://localhost:6080/vnc.html?autoconnect=1&resize=scale"
exec python3 -u WM_FO/WM_FO.py "$CENTRAL_HOST" "$CENTRAL_PORT" "$OPERARIO_ID"
