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
PORT = 6000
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
                "SELECT ID, Location, Registered, Last_Connection FROM registered_ws"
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
    
#Get de estación por ID
@app.route("/ws_registry/<ws_id>", methods=["GET"])
def obtener_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            filas = conn.execute(
                "SELECT ID, Location, Registered, Last_Connection FROM registered_ws WHERE ID = ?", (ws_id,)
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
    try:
        with get_db_connection() as conn:
            if location:
                conn.execute(
                    "INSERT INTO WS_REGISTRY (ID, Location, Registered, Last_Connection) VALUES (?, ?, ?, ?)",
                    (ws_id, location, 1, None),
                )
            else:
                conn.execute(
                    "INSERT INTO WS_REGISTRY (ID, Registered, Last_Connection) VALUES (?, ?, ?)",
                    (ws_id, 1, None),
                )
            conn.commit()
        return jsonify({"ok": True, "message": "Estación registrada correctamente"}), 201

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

        return jsonify({"ok": True, "message": "Estación eliminada correctamente"}), 200

    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500