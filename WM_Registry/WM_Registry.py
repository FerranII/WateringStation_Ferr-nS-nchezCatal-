import os
import shutil
import socket
import sys
import sqlite3
import requests
import threading

from flask import Flask, request, jsonify
app = Flask(__name__)

HEADER = 64
PORT = 5000
SERVER = "0.0.0.0"
ADDR = (SERVER, PORT)
FORMAT = 'utf-8'
FIN = "FIN"

############# BASE DE DATOS ###############################
if os.path.exists("/data"):
    DB_PATH = "/data/Registry_BD.db"
    if not os.path.exists(DB_PATH) and os.path.exists("Registry_BD.db"): shutil.copy("Registry_BD.db", DB_PATH)
else:
    DB_PATH = "Registry_BD.db"


def get_db_connection():
    conn = sqlite3.connect(DB_PATH, timeout=15.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn
    
###########REQUESTS HTTP##########
#Get de todas
@app.route("/ws_registry", methods=["GET"])
def obtener_estaciones():
    try:
        with get_db_connection() as conn:
            filas = conn.execute(
                "SELECT ID, Location, Registered, Last_Connection FROM WS_REGISTRY"
            ).fetchall()

        estaciones = [
            {
                "id": fila["ID"],
                "location": fila["Location"],
                "registered": bool(fila["Registered"]),
                "last_connection": fila["Last_Connection"],
            }
            for fila in filas
        ]
        return jsonify({"ok": True, "Estaciones": estaciones}), 200
    
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500
    
#Get de estación por ID
@app.route("/ws_registry/<ws_id>", methods=["GET"])
def obtener_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            filas = conn.execute(
                "SELECT ID, Location, Registered, Last_Connection FROM WS_REGISTRY WHERE ID = ?",
                (ws_id,),
            ).fetchall()

        estaciones = [
            {
                "id": fila["ID"],
                "location": fila["Location"],
                "registered": bool(fila["Registered"]),
                "last_connection": fila["Last_Connection"],
            }
            for fila in filas
        ]
        return jsonify({"ok": True, "estaciones": estaciones}), 200
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500

#POST de nueva estación
@app.route("/ws_registry", methods=["POST"])
def registrar_estacion():
    data = request.get_json(silent=True) or {}
    ws_id = data.get("id")
    location = data.get("location")
    if not ws_id:
        return jsonify({"ok": False, "error": "Falta el id"}), 400
    try:
        with get_db_connection() as conn:
            existe = conn.execute(
                "SELECT ID FROM WS_REGISTRY WHERE ID = ?", (ws_id,)
            ).fetchone()
            if existe:
                return jsonify({"ok": False, "error": "Estación ya registrada"}), 409

            conn.execute(
                "INSERT INTO WS_REGISTRY (ID, Location, Registered, Last_Connection) VALUES (?, ?, ?, ?)",
                (ws_id, location, 1, None),
            )
            conn.commit()
        return jsonify({"ok": True, "message": "Estación registrada"}), 201
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500

#DELETE de estación por ID
@app.route("/ws_registry/<ws_id>", methods=["DELETE"])
def eliminar_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            conn.execute(
                "DELETE FROM WS_REGISTRY WHERE ID = ?",
                (ws_id,),
            )
            conn.commit()

        return jsonify({"ok": True, "message": "Estación eliminada"}), 200

    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500
    
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)