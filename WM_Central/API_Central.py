import os
import shutil
import sqlite3
from flask import Flask, jsonify, request
app = Flask(__name__)

ESTADOS_VALIDOS = ["AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "OFFLINE"]

############# BASE DE DATOS ###############################
if os.path.exists("/data"):
    DB_PATH = "/data/Central_BD.db"
    if not os.path.exists(DB_PATH) and os.path.exists("Central_BD.db"): shutil.copy("Central_BD.db", DB_PATH)
else:
    DB_PATH = "Central_BD.db"

def get_db_connection():
    conn = sqlite3.connect(DB_PATH, timeout=15.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn

###########REQUESTS HTTP##########
@app.route("/ws", methods=["GET"])
def listar_estaciones():
    try:
        with get_db_connection() as conn:
            filas = conn.execute(
                "SELECT ID, Location, Volume, Status FROM WS ORDER BY ID ASC"
            ).fetchall()

        estaciones = [
            {
                "id": f["ID"],
                "location": f["Location"],
                "volume": f["Volume"],
                "status": f["Status"],
            }
            for f in filas
        ]
        return jsonify({"ok": True, "estaciones": estaciones}), 200
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/ws/<ws_id>", methods=["GET"])
def obtener_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            fila = conn.execute(
                "SELECT ID, Location, Volume, Status FROM WS WHERE ID = ?",
                (ws_id,),
            ).fetchone()

        if not fila:
            return jsonify({"ok": False, "error": "Estación no encontrada"}), 404

        return jsonify({
            "ok": True,
            "estacion": {
                "id": fila["ID"],
                "location": fila["Location"],
                "volume": fila["Volume"],
                "status": fila["Status"],
            },
        }), 200
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/ws/<ws_id>/status", methods=["PATCH"])
def cambiar_estado(ws_id):
    data = request.get_json(silent=True) or {}
    nuevo_estado = data.get("status")
    if nuevo_estado not in ESTADOS_VALIDOS:
        return jsonify({"ok": False, "error": "Estado no válido"}), 400

    try:
        with get_db_connection() as conn:
            cur = conn.execute(
                "UPDATE WS SET Status = ? WHERE ID = ?",
                (nuevo_estado, ws_id),
            )
            conn.commit()
            if cur.rowcount == 0:
                return jsonify({"ok": False, "error": "Estación no encontrada"}), 404

        return jsonify({"ok": True, "id": ws_id, "status": nuevo_estado}), 200
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/ws/<ws_id>", methods=["DELETE"])
def borrar_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            cur = conn.execute("DELETE FROM WS WHERE ID = ?", (ws_id,))
            conn.commit()
            if cur.rowcount == 0:
                return jsonify({"ok": False, "error": "Estación no encontrada"}), 404

        return jsonify({"ok": True, "message": "Estación eliminada"}), 200
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": str(e)}), 500


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5001))
    app.run(host="0.0.0.0", port=port)