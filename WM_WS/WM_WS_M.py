import base64
import getpass
import os
import socket
import ssl
import sys
import threading
import time
from urllib.parse import urlparse

import requests

from cifrado import cifrar, descifrar

HEADER = 64
FORMAT = 'utf-8'
REINTENTO_S = 5
REGISTRY_URL = os.environ.get("REGISTRY_URL", "")
ENGINE_HOST = os.environ.get("ENGINE_HOST", "localhost")  # en Docker, el nombre del contenedor del Engine

central = None          # socket cifrado con la Central (None = desconectado)
engine = None           # socket con el Engine
CLAVE = None
TOKEN = None
bloqueado = None        # motivo por el que hace falta reautenticarse desde el menu
ultimo_error = None
central_lock = threading.Lock()
engine_lock = threading.Lock()
despertar = threading.Event()


class Denegado(Exception):
    pass


########## TRAMAS ##########
def send(msg, sock):
    datos = msg.encode(FORMAT)
    sock.sendall(str(len(datos)).encode(FORMAT).ljust(HEADER) + datos)


def recv_exact(sock, n):
    datos = b""
    while len(datos) < n:
        trozo = sock.recv(n - len(datos))
        if not trozo:
            raise ConnectionError("conexión cerrada")
        datos += trozo
    return datos


def recv_msg(sock):
    longitud = int(recv_exact(sock, HEADER).decode(FORMAT).strip())
    return recv_exact(sock, longitud).decode(FORMAT)


def cerrar(sock):
    if sock:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()


########## ENGINE ##########
def conectar_engine():
    s = socket.create_connection((ENGINE_HOST, PORT_WS), timeout=5)
    send(f"REGISTRO_M#{ID_ESTACION}", s)
    if not recv_msg(s).startswith("STATUS#OK"):
        s.close()
        raise ConnectionError("el Engine rechazó la conexión")
    return s


def enviar_engine(msg, espera_respuesta=False):
    global engine
    with engine_lock:
        if engine is None:
            return None
        try:
            send(msg, engine)
            return recv_msg(engine) if espera_respuesta else None
        except (OSError, ValueError):
            cerrar(engine)
            engine = None
            return None


def avisar(texto):
    """Muestra el mensaje en el Monitor y en el Engine."""
    print(texto, flush=True)
    enviar_engine(f"AVISO#{texto}")


########## CENTRAL ##########
def pedir_token():
    """Token nuevo del Registry. None si el Registry no responde."""
    try:
        resp = requests.post(f"{REGISTRY_URL.rstrip('/')}/auth",
                             json={"id": ID_ESTACION, "password": PASSWORD},
                             timeout=10, allow_redirects=False)
        if resp.status_code == 401:
            raise Denegado("WM_Registry deniega la autenticación (estación no registrada o contraseña incorrecta)")
        if resp.status_code == 200:
            return resp.json()["token"]
        print(f"[REGISTRY ERROR] Respuesta inesperada ({resp.status_code}).")
    except (requests.RequestException, ValueError, KeyError):
        print("[REGISTRY ERROR] WM_Registry no responde.")
    return None


def obtener_clave(token):
    """Se autentica en la Central por TLS y devuelve la clave de cifrado."""
    ruta = os.environ.get("CENTRAL_CERT", os.path.join(os.path.dirname(os.path.abspath(__file__)), "central.crt"))
    contexto = ssl.create_default_context(cafile=ruta)
    with socket.create_connection((IP_CENTRAL, PORT_CENTRAL), timeout=10) as s:
        with contexto.wrap_socket(s, server_hostname="wm-central") as seguro:
            send(f"AUTH#{ID_ESTACION}#{token}", seguro)
            etiqueta, valor = recv_msg(seguro).split("#", 1)
    if etiqueta != "KEY":
        raise ConnectionError(f"la Central deniega la autenticación: {valor}")
    return base64.b64decode(valor)


def enviar_central(msg):
    with central_lock:
        if central is None:
            return
        try:
            send(cifrar(msg, CLAVE, ID_ESTACION, "WS>C"), central)
        except OSError:
            try:
                central.shutdown(socket.SHUT_RDWR)  # despierta al hilo que lee
            except OSError:
                pass


def leer_central(sock):
    trama = recv_msg(sock)
    if trama == "ERROR#CIFRADO":
        raise ValueError("la Central no entiende nuestra clave")
    try:
        return descifrar(trama, CLAVE, "C>WS")
    except Exception:
        raise ValueError("no se puede descifrar la respuesta")


def conectar_central():
    global central, CLAVE, TOKEN
    TOKEN = pedir_token() or TOKEN  # si el Registry está caído vale el anterior mientras no caduque
    if not TOKEN:
        raise ConnectionError("no hay token")
    CLAVE = obtener_clave(TOKEN)
    s = socket.create_connection((IP_CENTRAL, PORT_CENTRAL), timeout=10)
    try:
        send(cifrar(f"REGISTRO_M#{ID_ESTACION}#{UBICACION}", CLAVE, ID_ESTACION, "WS>C"), s)
        if not leer_central(s).startswith("STATUS#OK"):
            raise ConnectionError("la Central rechazó el registro")
    except Exception:
        s.close()
        raise
    s.settimeout(None)
    central = s


def hilo_central():
    global central, bloqueado, ultimo_error
    while True:
        if bloqueado:
            despertar.wait(1)
            despertar.clear()
            continue
        try:
            conectar_central()
            ultimo_error = None
            avisar("[INFO] Conectada con WM_Central. Clave de cifrado recibida.")
            while True:
                msg = leer_central(central)
                if msg == "REVOCADA":
                    bloqueado = "claves revocadas"
                    enviar_engine("SOLENOID#CLOSE")
                    avisar("[AVISO] WM_Central ha revocado las claves. Fuera de servicio. Pulsa 'a' en el Monitor.")
                    break
                if msg.startswith("SOLENOID"):
                    print(f"Orden de la Central: {msg}")
                    enviar_engine(msg)
        except Denegado as e:
            bloqueado = "denegada"
            avisar(f"[ERROR] {e}. Pulsa 'a' en el Monitor.")
        except ValueError:
            bloqueado = "error de clave"
            avisar("[ERROR] Mensajes con WM_Central no comprensibles. Pulsa 'a' en el Monitor.")
        except Exception as e:
            if str(e) != ultimo_error or central is not None:
                avisar(f"[ERROR] Imposible conectar con WM_Central ({e}). Reintentando...")
                ultimo_error = str(e)
        with central_lock:
            cerrar(central)
            central = None
        if not bloqueado:
            despertar.wait(REINTENTO_S)
            despertar.clear()


def hilo_salud():
    global engine
    anterior = None
    engine_caido = False
    while True:
        if engine is None:
            try:
                nuevo = conectar_engine()
                with engine_lock:
                    engine = nuevo
                print("[INFO] Conectada con el Engine.")
                engine_caido = False
            except (OSError, ValueError) as e:
                if not engine_caido:
                    print(f"[ERROR] Imposible conectar con el Engine: {e}")
                    engine_caido = True
        respuesta = enviar_engine("Health-Check", espera_respuesta=True)
        if respuesta and respuesta.startswith("HEALTH_UPDATE"):
            partes = respuesta.split("#")
            estado = (partes[1], partes[4])
            if estado != anterior:  # solo se escribe cuando cambia la salud o la válvula
                print(f"Engine: salud={partes[1]} válvula={'abierta' if partes[4] == 'True' else 'cerrada'}")
                anterior = estado
            enviar_central(f"STATUS_ENGINE#{ID_ESTACION}#{'#'.join(partes[1:])}")
        else:
            anterior = None
            enviar_central(f"STATUS_ENGINE#{ID_ESTACION}#LEAK")
        time.sleep(1.0)


########## MAIN ##########
if __name__ == "__main__":
    if len(sys.argv) != 6:
        sys.exit("Uso: python WM_WS_M.py <PORT_WS> <IP_CENTRAL> <PORT_CENTRAL> <ID_ESTACION> <UBICACION>")
    PORT_WS, IP_CENTRAL, PORT_CENTRAL = int(sys.argv[1]), sys.argv[2], int(sys.argv[3])
    ID_ESTACION, UBICACION = sys.argv[4], sys.argv[5]

    destino = urlparse(REGISTRY_URL)
    if destino.scheme != "https" and destino.hostname not in ("localhost", "127.0.0.1"):
        sys.exit("[REGISTRY ERROR] Define REGISTRY_URL con https://")
    PASSWORD = os.environ.get("WS_PASSWORD") or getpass.getpass(f"Contraseña de {ID_ESTACION}: ")

    threading.Thread(target=hilo_salud, daemon=True).start()
    threading.Thread(target=hilo_central, daemon=True).start()

    print("Menú: a = reautenticar | c = alterar la clave (prueba) | k = salir")
    try:
        while True:
            tecla = input().strip().lower()
            if tecla == 'k':
                break
            if tecla == 'c':
                CLAVE = os.urandom(32)
                print("[PRUEBA] Clave local alterada.")
            elif tecla == 'a':
                print("[INFO] Reautenticando...")
                if not os.environ.get("WS_PASSWORD"):
                    PASSWORD = getpass.getpass(f"Contraseña de {ID_ESTACION}: ")
                with central_lock:
                    if central:
                        try:
                            central.shutdown(socket.SHUT_RDWR)
                        except OSError:
                            pass
                bloqueado = None
                ultimo_error = None
                despertar.set()
    except KeyboardInterrupt:
        pass
    except EOFError:  # sin terminal (docker sin -it): sigue funcionando, solo sin menú
        print("Sin terminal: el Monitor sigue funcionando sin menú.")
        threading.Event().wait()