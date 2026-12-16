import os
import shutil
import socket
import sys
import sqlite3
import requests
import threading
import hmac
import secrets
import time
from functools import wraps

import jwt
from werkzeug.security import generate_password_hash, check_password_hash

from flask import Flask, request, jsonify
app = Flask(__name__)

# Secretos solo en variables de entorno
API_KEY = os.environ.get("REGISTRY_API_KEY", "")
TOKEN_SECRET = os.environ.get("TOKEN_SECRET", "")
TOKEN_TTL = int(os.environ.get("TOKEN_TTL", 300))  # segundos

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
    
def auditar(quien, accion, detalle=""):
    ip = request.headers.get("X-Real-IP") or request.remote_addr
    fecha = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[AUDITORIA] {fecha} | {quien} | {ip} | {accion} | {detalle}", flush=True)
    try:
        with get_db_connection() as conn:
            conn.execute("INSERT INTO AUDITORIA VALUES (?, ?, ?, ?, ?)", (fecha, quien, ip, accion, detalle))
    except sqlite3.Error as e:
        print(f"[DB ERROR] No se pudo auditar: {e}", flush=True)


def requiere_api_key(f):
    @wraps(f)
    def envoltura(*args, **kwargs):
        recibida = request.headers.get("X-API-Key", "")
        if not hmac.compare_digest(recibida.encode(), API_KEY.encode()):
            auditar("desconocido", "ACCESO_DENEGADO", f"{request.method} {request.path}")
            return jsonify({"ok": False, "error": "No autorizado"}), 401
        return f(*args, **kwargs)
    return envoltura


@app.route("/auth", methods=["POST"])
def autenticar():
    data = request.get_json(silent=True) or {}
    ws_id, password = data.get("id"), data.get("password")
    if not isinstance(ws_id, str) or not isinstance(password, str):
        return jsonify({"ok": False, "error": "Faltan el id o la contraseña"}), 400
    with get_db_connection() as conn:
        fila = conn.execute(
            "SELECT Password_Hash FROM WS_REGISTRY WHERE ID = ? AND Registered = 1", (ws_id,)
        ).fetchone()
    if not fila or not fila["Password_Hash"] or not check_password_hash(fila["Password_Hash"], password):
        auditar(ws_id, "AUTENTICACION_FALLIDA")
        return jsonify({"ok": False, "error": "Autenticación denegada"}), 401

    ahora = int(time.time())
    token = jwt.encode({"sub": ws_id, "iat": ahora, "exp": ahora + TOKEN_TTL}, TOKEN_SECRET, algorithm="HS256")
    with get_db_connection() as conn:
        conn.execute("UPDATE WS_REGISTRY SET Last_Connection = ? WHERE ID = ?", (ahora, ws_id))
    auditar(ws_id, "AUTENTICACION_OK", f"token válido {TOKEN_TTL}s")
    return jsonify({"ok": True, "token": token, "expires_in": TOKEN_TTL}), 200


###########REQUESTS HTTP##########
#Get de todas
@app.route("/ws_registry", methods=["GET"])
@requiere_api_key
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
@requiere_api_key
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
@requiere_api_key
def registrar_estacion():
    data = request.get_json(silent=True) or {}
    ws_id = data.get("id")
    location = data.get("location")
    if not ws_id:
        return jsonify({"ok": False, "error": "Falta el id"}), 400
    try:
        password = secrets.token_urlsafe(24)
        with get_db_connection() as conn:
            existe = conn.execute(
                "SELECT Password_Hash FROM WS_REGISTRY WHERE ID = ?", (ws_id,)
            ).fetchone()
            if existe and existe["Password_Hash"]:
                return jsonify({"ok": False, "error": "Estación ya registrada"}), 409

            if existe:  # estacion anterior a la autenticacion: se le asigna contrasena
                conn.execute("UPDATE WS_REGISTRY SET Password_Hash = ?, Registered = 1 WHERE ID = ?",
                             (generate_password_hash(password), ws_id))
            else:
                conn.execute(
                    "INSERT INTO WS_REGISTRY (ID, Location, Registered, Last_Connection, Password_Hash) VALUES (?, ?, ?, ?, ?)",
                    (ws_id, location, 1, None, generate_password_hash(password)),
                )
        auditar("admin", "ALTA", ws_id)
        return jsonify({"ok": True, "message": "Estación registrada", "password": password}), 201
    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500

#DELETE de estación por ID
@app.route("/ws_registry/<ws_id>", methods=["DELETE"])
@requiere_api_key
def eliminar_estacion(ws_id):
    try:
        with get_db_connection() as conn:
            borradas = conn.execute(
                "DELETE FROM WS_REGISTRY WHERE ID = ?",
                (ws_id,),
            ).rowcount
            conn.commit()

        if not borradas:
            return jsonify({"ok": False, "error": "La estación no existe"}), 404
        auditar("admin", "BAJA", ws_id)
        return jsonify({"ok": True, "message": "Estación eliminada"}), 200

    except sqlite3.Error as e:
        return jsonify({"ok": False, "error": f"Error en base de datos: {e}"}), 500
    
if len(API_KEY) < 16 or len(TOKEN_SECRET) < 32:
    sys.exit("[ERROR] Configura REGISTRY_API_KEY (16+ caracteres) y TOKEN_SECRET (32+ caracteres)")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port)