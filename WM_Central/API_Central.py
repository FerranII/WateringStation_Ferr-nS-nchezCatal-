import json
import os
import socket
from flask import Flask, jsonify, request

app = Flask(__name__)

HEADER = 64
FORMAT = "utf-8"
WM_CENTRAL_HOST = os.environ.get("WM_CENTRAL_HOST", "localhost")
WM_CENTRAL_PORT = int(os.environ.get("WM_CENTRAL_PORT", 5050))
SOCKET_TIMEOUT = float(os.environ.get("WM_CENTRAL_TIMEOUT", "10.0"))
ESTADOS_VALIDOS = ["AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "OFFLINE"]

def recvall(sock, n):
    chunks = []
    recibido = 0
    while recibido < n:
        parte = sock.recv(min(n - recibido, 4096))
        if not parte:
            return None
        chunks.append(parte)
        recibido += len(parte)
    return b"".join(chunks)

#### Socket con Central #######
def enviar_central(comando, reintentos_timeout=0):
    ultimo_error = None
    for intento in range(reintentos_timeout + 1):
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(SOCKET_TIMEOUT)
                sock.connect((WM_CENTRAL_HOST, WM_CENTRAL_PORT))

                mensaje = comando.encode(FORMAT)
                longitud = str(len(mensaje)).encode(FORMAT)
                longitud += b" " * (HEADER - len(longitud))
                sock.sendall(longitud)
                sock.sendall(mensaje)

                raw_len = recvall(sock, HEADER)
                if not raw_len:
                    return None
                msg_len = int(raw_len.decode(FORMAT).strip())
                cuerpo = recvall(sock, msg_len)
                if cuerpo is None:
                    return None
                return cuerpo.decode(FORMAT)
        except (TimeoutError, socket.timeout) as e:
            ultimo_error = e
            if intento < reintentos_timeout:
                continue
            raise
        except Exception as e:
            ultimo_error = e
            raise
    raise ultimo_error


def enviar_orden(comando):
    respuesta = enviar_central(comando)
    if not respuesta or not respuesta.startswith("STATUS#OK"):
        motivo = respuesta.split("#")[-1] if respuesta else "respuesta vacía"
        raise RuntimeError(motivo)


def obtener_resumen_central():
    respuesta = enviar_central("GET_ALL_WS", reintentos_timeout=1)
    if not respuesta:
        raise RuntimeError("Respuesta vacía de WM_Central")
    datos = json.loads(respuesta)
    filas = datos.get("estaciones") or []
    alertas = datos.get("alertas") or {}
    estaciones = [
        {
            "id": f[0],
            "location": f[1],
            "volume": f[2],
            "status": f[3],
            "weather": alertas.get(f[0]),
        }
        for f in filas
    ]
    return {
        "estaciones": estaciones,
        "logs_kafka": datos.get("logs_kafka") or [],
    }


################## API REST ##########
@app.route("/ws", methods=["GET"])
def listar_estaciones():
    try:
        resumen = obtener_resumen_central()
        return jsonify({
            "ok": True,
            "estaciones": resumen["estaciones"],
            "logs_kafka": resumen["logs_kafka"],
        }), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"No se pudo obtener estaciones desde WM_Central: {e}"}), 503


@app.route("/ws/<ws_id>", methods=["GET"])
def obtener_estacion(ws_id):
    try:
        resumen = obtener_resumen_central()
        for est in resumen["estaciones"]:
            if est["id"] == ws_id:
                return jsonify({"ok": True, "estacion": est}), 200
        return jsonify({"ok": False, "error": "Estación no encontrada"}), 404
    except Exception as e:
        return jsonify({"ok": False, "error": f"No se pudo consultar WM_Central: {e}"}), 503


@app.route("/ws/<ws_id>/status", methods=["PATCH"])
def cambiar_estado(ws_id):
    data = request.get_json(silent=True) or {}
    nuevo_estado = data.get("status")
    if nuevo_estado not in ESTADOS_VALIDOS:
        return jsonify({"ok": False, "error": "Estado no válido"}), 400

    try:
        if nuevo_estado == "AVAILABLE":
            enviar_orden(f"ACTIVATE#{ws_id}")
        elif nuevo_estado == "WATERING":
            enviar_orden(f"SOLENOID#{ws_id}#OPEN")
        elif nuevo_estado == "OUT_OF_SERVICE":
            enviar_orden(f"SOLENOID#{ws_id}#CLOSE")
        return jsonify({"ok": True, "id": ws_id, "status": nuevo_estado}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"Error comunicando con WM_Central: {e}"}), 503


@app.route("/ws/<ws_id>", methods=["DELETE"])
def borrar_estacion(ws_id):
    try:
        enviar_orden(f"DELETE#{ws_id}")
        return jsonify({"ok": True, "message": "Comando de eliminación enviado a WM_Central"}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"Error comunicando con WM_Central: {e}"}), 503


@app.route("/ws/<ws_id>/revoke", methods=["POST"])
def revocar_estacion(ws_id):
    try:
        enviar_orden(f"REVOKE#{ws_id}")
        return jsonify({"ok": True, "message": "Claves revocadas"}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"Error comunicando con WM_Central: {e}"}), 503


def limpiar(texto, maximo=200):
    return str(texto or "").replace("#", " ").replace("\r", " ").replace("\n", " ")[:maximo]


@app.route("/weather/error", methods=["POST"])
def recibir_error_clima():
    data = request.get_json(silent=True) or {}
    estacion_id = limpiar(data.get("ws_id"), 40)
    if not estacion_id:
        return jsonify({"ok": False, "error": "Falta ws_id"}), 400
    try:
        enviar_orden(f"WEATHER_ERR#{estacion_id}#{limpiar(data.get('error'))}")
        return jsonify({"ok": True}), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"Error comunicando con WM_Central: {e}"}), 503


@app.route("/ws/<ws_id>/weather-alert", methods=["POST"])
@app.route("/weather/alert", methods=["POST"])
def recibir_alerta_clima(ws_id=None):
    data = request.get_json(silent=True) or {}
    estacion_id = ws_id or data.get("ws_id")
    alerta = bool(data.get("alert"))
    motivo = data.get("reason", "")
    ciudad = data.get("location", "")

    if not estacion_id:
        return jsonify({"ok": False, "error": "Falta ws_id"}), 400

    try:
        # Central decide: riego en curso termina antes de pasar a fuera de servicio; al cancelar restaura
        enviar_orden(f"WEATHER#{limpiar(estacion_id, 40)}#{1 if alerta else 0}#{limpiar(motivo)}")
        return jsonify({
            "ok": True,
            "ws_id": estacion_id,
            "location": ciudad,
            "alert": alerta,
            "reason": motivo,
        }), 200
    except Exception as e:
        return jsonify({"ok": False, "error": f"Error enviando alerta a WM_Central: {e}"}), 503


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5051))
    app.run(host="0.0.0.0", port=port)