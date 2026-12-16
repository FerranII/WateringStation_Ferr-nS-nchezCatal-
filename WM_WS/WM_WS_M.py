import os
import socket
import sys
import time
import threading
import requests
import base64
import ssl
from cifrado import cifrar, descifrar
import getpass
from urllib.parse import urlparse

HEADER = 64
SERVER = "0.0.0.0"
FORMAT = 'utf-8'
FIN = "FIN"
INIT = "INIT"

_ultimo_mensaje = None
_print_lock = threading.Lock()


def imprimir_sin_repetir(mensaje):
    global _ultimo_mensaje
    with _print_lock:
        if mensaje != _ultimo_mensaje:
            print(mensaje)
            _ultimo_mensaje = mensaje

def send(msg, client):
    message = msg.encode(FORMAT)
    msg_length = len(message)
    send_length = str(msg_length).encode(FORMAT)
    send_length += b' ' * (HEADER - len(send_length))
    client.send(send_length)
    client.send(message)

def obtener_clave(ip, puerto, ws_id, token):
    ruta = os.environ.get("CENTRAL_CERT", os.path.join(os.path.dirname(os.path.abspath(__file__)), "central.crt"))
    contexto = ssl.create_default_context(cafile=ruta)  # certificado de Central
    with socket.create_connection((ip, puerto), timeout=10) as s:
        with contexto.wrap_socket(s, server_hostname="wm-central") as seguro:
            send(f"AUTH#{ws_id}#{token}", seguro)
            etiqueta, valor = recv_msg(seguro).split("#", 1)
    if etiqueta != "KEY":
        raise PermissionError(valor)
    return base64.b64decode(valor)

def send_central(msg, client):
    send(cifrar(msg, CLAVE, ID_ESTACION, "WS>C"), client)

def descifrar_central(trama):
    if trama == "ERROR#CIFRADO":
        raise ValueError("Mensajes con WM_Central no comprensibles (la Central rechaza la clave)")
    try:
        return descifrar(trama, CLAVE, "C>WS")
    except Exception:
        raise ValueError("Mensajes con WM_Central no comprensibles")

def recv_msg(client):
    msg_length = client.recv(HEADER).decode(FORMAT)
    if msg_length:
        msg_length = int(msg_length.strip())
        return client.recv(msg_length).decode(FORMAT)
    return ""


REGISTRY_URL = os.environ.get("REGISTRY_URL", "")


def autenticar_en_registry(ws_id):
    """Devuelve un token temporal, o None si el Registry deniega o no responde."""
    destino = urlparse(REGISTRY_URL)
    if destino.scheme != "https" and destino.hostname not in ("localhost", "127.0.0.1"):
        print("[REGISTRY ERROR] Define REGISTRY_URL con https://")
        return None

    password = os.environ.get("WS_PASSWORD") or getpass.getpass(f"Contraseña de {ws_id}: ")
    try:
        resp = requests.post(f"{REGISTRY_URL.rstrip('/')}/auth",
                             json={"id": ws_id, "password": password},
                             timeout=10, allow_redirects=False)
        if resp.status_code == 200:
            return resp.json()["token"]
        if resp.status_code == 401:
            print(f"[REGISTRY ERROR] Autenticación denegada: '{ws_id}' no está registrada o la contraseña es incorrecta.")
        else:
            print(f"[REGISTRY ERROR] Respuesta inesperada ({resp.status_code}).")
    except (requests.RequestException, ValueError, KeyError) as e:
        print(f"[REGISTRY ERROR] WM_Registry no responde: {e}")
    return None

def check_engine(client_engine, client_central):
    try:
        while True:
            msg = "Health-Check"

            send(msg, client_engine)
            imprimir_sin_repetir(f"Enviado al Engine: {msg}")
            msg_length = client_engine.recv(HEADER).decode(FORMAT)
            if msg_length:
                msg_length = int(msg_length.strip())
                msg_engine = client_engine.recv(msg_length).decode(FORMAT)
                imprimir_sin_repetir(f"Datos recibidos del Engine: {msg_engine}")

                trama_Health_Central = None
                partes = msg_engine.split("#")
                if "HEALTH_UPDATE" in msg_engine:
                    datos_engine = "#".join(partes[1:])
                    trama_Health_Central = f"STATUS_ENGINE#{ID_ESTACION}#{datos_engine}"

                if trama_Health_Central:
                    send_central(trama_Health_Central, client_central)
            time.sleep(1.0)

    except Exception as e:
        print(f"[ERROR] Conexión interrumpida con el Engine o Central: {e}")
        try:
            trama_Averia_Central = f"STATUS_ENGINE#{ID_ESTACION}#LEAK"
            send_central(trama_Averia_Central, client_central)
        except:
            pass

    finally:
        client_engine.close()

def handle_central(client_engine, client_central):
    try:
        while True:
            msg_length = client_central.recv(HEADER).decode(FORMAT)
            if msg_length:
                msg_length = int(msg_length.strip())
                msg_central = descifrar_central(client_central.recv(msg_length).decode(FORMAT))

                if "SOLENOID" in msg_central:
                    print("recibido desde central")
                    send(msg_central, client_engine)
            else:
                break
    except Exception as e:
        print(f"[ERROR] {e}. Reinicia el Monitor para volver a autenticarte.")


########## MAIN ##########
# Formato: <PORT_WS> <IP_CENTRAL> <PORT_CENTRAL> <ID_ESTACION> <UBICACION>
if len(sys.argv) == 6:
    PORT_WS = int(sys.argv[1])
    IP_CENTRAL = sys.argv[2]
    PORT_CENTRAL = int(sys.argv[3])
    ID_ESTACION = sys.argv[4]
    UBICACION = sys.argv[5]

    # Registry
    TOKEN = autenticar_en_registry(ID_ESTACION)
    if not TOKEN:
        sys.exit(1)
    print(f"[INFO] Estación '{ID_ESTACION}' autenticada en WM_Registry.")

    try:
        CLAVE = obtener_clave(IP_CENTRAL, PORT_CENTRAL, ID_ESTACION, TOKEN)
        print("[INFO] Autenticada en WM_Central, clave de cifrado recibida.")
    except Exception as e:
        print(f"[ERROR CRÍTICO] No se pudo autenticar en WM_Central: {e}")
        sys.exit(1)

    try:  # Central
        ADDR_CENTRAL = (IP_CENTRAL, PORT_CENTRAL)
        client_central = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_central.connect(ADDR_CENTRAL)

        tramaRegistroCentral = f"REGISTRO_M#{ID_ESTACION}#{UBICACION}"
        send_central(tramaRegistroCentral, client_central)

        respuestaCentral = descifrar_central(recv_msg(client_central))
        print("Recibo de la Central: ", respuestaCentral)
        respuestaEsperada = "STATUS#OK#Estacion registrada correctamente"

        if respuestaCentral.strip() == respuestaEsperada:
            print("Estación registrada en la Central")
        else:
            print("ERROR: La Central rechazó el registro")
            client_central.close()
            sys.exit(1)

    except Exception as e:
        print(f"[ERROR CRÍTICO] Imposible conectar con la Central en {IP_CENTRAL}:{PORT_CENTRAL}: {e}")
        sys.exit(1)

    try:  # Engine
        ADDR_WS = ("localhost", PORT_WS)
        client_engine = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_engine.connect(ADDR_WS)

        tramaRegistroEngine = f"REGISTRO_M#{ID_ESTACION}"
        send(tramaRegistroEngine, client_engine)

        respuestaEngine = recv_msg(client_engine)
        print("Recibo del Engine: ", respuestaEngine)
        respuestaEsperadaEngine = "STATUS#OK#Estacion conectada a Engine correctamente"

        if respuestaEngine.strip() == respuestaEsperadaEngine:
            print("Estación conectada con el Engine")
        else:
            print("ERROR: El Engine rechazó la conexión.")
            client_engine.close()
            if client_central:
                client_central.close()
            sys.exit(1)

    except Exception as e:
        print(f"[ERROR CRÍTICO] Imposible conectar con el Engine en localhost:{PORT_WS}: {e}")
        if client_central:
            client_central.close()
        sys.exit(1)

    hilo_engine = threading.Thread(target=check_engine, args=(client_engine, client_central), daemon=True)
    hilo_engine.start()
    hilo_central = threading.Thread(target=handle_central, args=(client_engine, client_central), daemon=True)
    hilo_central.start()

    try:
        while True:
            tecla = input()
            if tecla.strip().lower() == 'k':
                break
            if tecla.strip().lower() == 'c':
                CLAVE = os.urandom(32)
                print("[PRUEBA] Clave local alterada.")
    except Exception as e:
        print(f"Error en la entrada: {e}")
    finally:
        client_central.close()
        client_engine.close()
else:
    print("Oops!. Parece que algo falló. Necesito estos argumentos: <PORT_WS> <IP_CENTRAL> <PORT_CENTRAL> <ID_ESTACION> <UBICACION> ")