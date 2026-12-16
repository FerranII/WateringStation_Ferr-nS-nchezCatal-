import socket
import threading
import json
import base64
import sys
import ssl
import tempfile
import jwt
from cifrado import cifrar, descifrar
import time
import sqlite3
import os
import shutil
from kafka import KafkaProducer

HEADER = 64
PORT = 5050
SERVER = "0.0.0.0"
ADDR = (SERVER, PORT)
FORMAT = 'utf-8'
FIN = "FIN"
MAX_CONEXIONES = 250
NUMERO_CLIENTES = 0
POS_ID, POS_LOCATION, POS_VOLUME, POS_STATUS = 0, 1, 2, 3
ESTADOS_VALIDOS = ["AVAILABLE", "WATERING", "LEAK", "OUT_OF_SERVICE", "OFFLINE"]

clientes_monitores = {}
LOCK_MONITORES = threading.Lock()
LATIDO_TIMEOUT = 5

historial_kafka = []


def recvall(conn, n):
    chunks = []
    recibido = 0
    while recibido < n:
        parte = conn.recv(min(n - recibido, 4096))
        if not parte:
            return None
        chunks.append(parte)
        recibido += len(parte)
    return b"".join(chunks)


TOKEN_SECRET = os.environ.get("TOKEN_SECRET", "")  # el mismo que en WM_Registry
claves_ws = {}  # clave AES de cada WS, solo en memoria


def crear_contexto_tls():
    with tempfile.TemporaryDirectory() as carpeta:
        rutas = []
        for variable in ("TLS_CERT", "TLS_KEY"):
            ruta = os.path.join(carpeta, variable)
            with open(ruta, "wb") as f:
                f.write(base64.b64decode(os.environ[variable]))
            rutas.append(ruta)
        contexto = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        contexto.load_cert_chain(*rutas)
    return contexto


def autenticar_ws(conn, addr):
    """Canal TLS: recibe AUTH#id#token y devuelve la clave de cifrado."""
    conn.settimeout(10)
    with contexto_tls.wrap_socket(conn, server_side=True) as seguro:
        cabecera = recvall(seguro, HEADER)
        longitud = int(cabecera.decode(FORMAT).strip())
        if not 0 < longitud <= 4096:
            raise ValueError("Longitud no valida")
        etiqueta, ws_id, token = recvall(seguro, longitud).decode(FORMAT).split("#", 2)
        try:
            datos = jwt.decode(token, TOKEN_SECRET, algorithms=["HS256"], options={"require": ["exp", "sub"]})
            if etiqueta != "AUTH" or datos["sub"] != ws_id:
                raise jwt.InvalidTokenError("el token es de otra estacion")
        except jwt.InvalidTokenError as e:
            print(f"[AUDITORIA] {time.strftime('%Y-%m-%d %H:%M:%S')} | {ws_id} | {addr[0]} | AUTENTICACION_FALLIDA | {e}")
            send("DENEGADO#Token no valido o caducado", seguro)
            return
        clave = os.urandom(32)
        with LOCK_MONITORES:
            claves_ws[ws_id] = clave
        send(f"KEY#{base64.b64encode(clave).decode()}", seguro)
        print(f"[AUDITORIA] {time.strftime('%Y-%m-%d %H:%M:%S')} | {ws_id} | {addr[0]} | AUTENTICACION_OK | clave entregada")


def send_ws(msg, conn, ws_id):
    send(cifrar(msg, claves_ws[ws_id], ws_id, "C>WS"), conn)


def error_cifrado(conn, ws_id, addr):
    print(f"[CIFRADO] Imposible conectar con WS {ws_id} ({addr[0]}). Mensajes no comprensibles.")
    send_kafka("ERROR_CIFRADO (mensajes no comprensibles)", ws_id, "OFFLINE")
    send("ERROR#CIFRADO", conn)


LOCK_CLIMA = threading.RLock()
alertas_clima = {}        # WS con alerta meteorologica activa -> motivo
parada_por_clima = set()  # WS que la alerta ha dejado (o va a dejar) fuera de servicio


def registrar_evento(texto):
    """Linea para el log de Central y para el Front."""
    linea = f"[{time.strftime('%H:%M:%S')}] {texto}"
    print(linea, flush=True)
    with LOCK_MONITORES:
        historial_kafka.append(linea)
        if len(historial_kafka) > 50:
            historial_kafka.pop(0)


def cerrar_valvula(ws_id):
    with LOCK_MONITORES:
        conn_ws = clientes_monitores.get(ws_id)
    if conn_ws and ws_id in claves_ws:
        send_ws("SOLENOID#CLOSE", conn_ws, ws_id)


def aplicar_clima(ws_id, alerta, motivo):
    """Weather repite el estado en cada consulta: solo se actua cuando cambia."""
    with LOCK_CLIMA:
        datos = obtener_WS(ws_id)
        if not datos:
            return f"STATUS#ERROR#La estacion {ws_id} no existe"
        estado = datos[POS_STATUS]
        activa = ws_id in alertas_clima
        if alerta:
            alertas_clima[ws_id] = motivo
            if activa:
                return "STATUS#OK#Alerta ya registrada"
            print(f"[AUDITORIA] {time.strftime('%Y-%m-%d %H:%M:%S')} | WM_W | - | ALERTA_CLIMA | {ws_id}: {motivo}")
            if estado == "WATERING":
                # el riego termina con normalidad y despues la WS queda fuera de servicio
                parada_por_clima.add(ws_id)
                registrar_evento(f"ALERTA_CLIMA -> Estación {ws_id}: {motivo}. Riego en curso: al terminar pasará a fuera de servicio")
            else:
                registrar_evento(f"ALERTA_CLIMA -> Estación {ws_id}: {motivo}")
                if estado == "AVAILABLE":
                    parada_por_clima.add(ws_id)
                    cerrar_valvula(ws_id)
                    actualizar_estado_WS(ws_id, "OUT_OF_SERVICE")
            return "STATUS#OK#Alerta registrada"

        if not activa:
            return "STATUS#OK#Sin alerta"
        del alertas_clima[ws_id]
        restaurar = ws_id in parada_por_clima
        parada_por_clima.discard(ws_id)
        print(f"[AUDITORIA] {time.strftime('%Y-%m-%d %H:%M:%S')} | WM_W | - | FIN_ALERTA_CLIMA | {ws_id}")
        registrar_evento(f"FIN_ALERTA_CLIMA -> Estación {ws_id}: clima favorable")
        if restaurar and estado == "OUT_OF_SERVICE" and ws_id in clientes_monitores:
            actualizar_estado_WS(ws_id, "AVAILABLE")
            registrar_evento(f"Estación {ws_id} restaurada tras la alerta")
        return "STATUS#OK#Alerta cancelada"


def clima_error(ws_id, mensaje):
    if mensaje:
        registrar_evento(f"ERROR_CLIMA -> Estación {ws_id}: {mensaje}")
    else:
        registrar_evento(f"CLIMA_RESTABLECIDO -> Estación {ws_id}: conexión con OpenWeather restablecida")


def revocar_claves(ws_id):
    """Borra la clave de una WS y la deja fuera de servicio hasta que se reautentique."""
    with LOCK_MONITORES:
        conn_ws = clientes_monitores.pop(ws_id, None)
    if ws_id not in claves_ws:
        return f"STATUS#ERROR#La estacion {ws_id} no tiene claves activas"
    if conn_ws:
        send_ws("REVOCADA", conn_ws, ws_id)
    with LOCK_MONITORES:
        claves_ws.pop(ws_id, None)
    actualizar_estado_WS(ws_id, "OUT_OF_SERVICE")
    send_kafka("CLAVES_REVOCADAS", ws_id, "OUT_OF_SERVICE")
    if conn_ws:
        try:
            conn_ws.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
    print(f"[AUDITORIA] {time.strftime('%Y-%m-%d %H:%M:%S')} | {ws_id} | - | CLAVES_REVOCADAS | orden del panel")
    return "STATUS#OK#Claves revocadas"


def send(msg, client):
    try:
        message = msg.encode(FORMAT)
        msg_length = len(message)
        send_length = str(msg_length).encode(FORMAT)
        send_length += b' ' * (HEADER - len(send_length))
        client.sendall(send_length)
        client.sendall(message)
    except Exception as e:
        print(f"[ERROR SEND] No se pudo enviar mensaje al cliente: {e}")


if os.path.exists("/data"):
    DB_PATH = "/data/Central_BD.db"
    if not os.path.exists(DB_PATH) and os.path.exists("Central_BD.db"):
        shutil.copy("Central_BD.db", DB_PATH)
else:
    DB_PATH = "Central_BD.db"


def get_db_connection():
    conexion = sqlite3.connect(DB_PATH, timeout=15.0)
    conexion.execute("PRAGMA journal_mode=WAL;")
    return conexion


def obtener_WS(ID):
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("SELECT ID, Location, Volume, Status FROM WS WHERE ID = ?", (ID,))
            resultado = cursor.fetchone()
            return resultado
    except Exception as e:
        print(f"[DB ERROR] No se pudo leer la base de datos: {e}")
        return []


def obtener_todas_WS():
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("SELECT ID, Location, Volume, Status FROM WS ORDER BY ID ASC")
            resultados = cursor.fetchall()
            return resultados
    except Exception as e:
        print(f"[DB ERROR] No se pudo leer la base de datos: {e}")
        return []


def insertar_WS(ID, Location):
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("""INSERT OR IGNORE INTO WS (ID, Location) VALUES (?, ?)""", (ID, Location))
            conexion.commit()
    except Exception as e:
        print(f"[DB ERROR]: {e}")


def delete_WS(ID):
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("DELETE FROM WS WHERE ID = ?", (ID,))
            conexion.commit()
        print(f"[DB SUCCESS] Estación {ID} eliminada correctamente.")
        send_kafka("ELIMINACION_ESTACION", ID, "OFFLINE")
    except Exception as e:
        print(f"[DB ERROR]: {e}")


def actualizar_volumen_WS(ID, volume):
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("""UPDATE WS SET Volume = ? WHERE ID = ?""", (float(volume), ID))
            conexion.commit()
    except Exception as e:
        print(f"[DB ERROR] No se pudo actualizar el volumen: {e}")


def actualizar_estado_WS(ID, Status):
    if Status not in ESTADOS_VALIDOS:
        return
    with LOCK_CLIMA:
        if Status == "AVAILABLE" and ID in alertas_clima:
            Status = "OUT_OF_SERVICE"  # con alerta no puede quedar disponible
            parada_por_clima.add(ID)
    try:
        with get_db_connection() as conexion:
            cursor = conexion.cursor()
            cursor.execute("SELECT Status FROM WS WHERE ID = ?", (ID,))
            resultado = cursor.fetchone()
            if not resultado:
                return
            old_estado = resultado[0]

            cursor.execute("UPDATE WS SET Status = ? WHERE ID = ?", (Status, ID))
            conexion.commit()

        print(f"[DB SUCCESS] Estación {ID} actualizada de '{old_estado}' a '{Status}'.")
        send_kafka("CAMBIO_ESTADO", ID, Status)
    except Exception as e:
        print(f"[DB ERROR] No se pudo resolver el estado: {e}")


KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")

try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("Productor conectado")
except Exception as e:
    print(f"No se pudo conectar a Kafka: {e}")
    producer = None


def send_kafka(tipo_evento, id_estacion, estado, ubicacion=""):
    texto_log = f"[{time.strftime('%H:%M:%S')}] {tipo_evento} -> Estación {id_estacion} ({estado})"
    with LOCK_MONITORES:
        historial_kafka.append(texto_log)
        if len(historial_kafka) > 50:
            historial_kafka.pop(0)

    if not producer:
        return
    try:
        mensaje = {
            "evento": tipo_evento,
            "id_estacion": id_estacion,
            "estado": estado,
            "ubicacion": ubicacion,
            "timestamp": time.time()
        }
        producer.send("Watering_Station", value=mensaje)
        print(f"[KAFKA] Evento enviado: {tipo_evento} -> Estación {id_estacion}")
    except Exception as e:
        print(f"[KAFKA ERROR] Fallo al enviar mensaje a Kafka: {e}")


def start():
    global NUMERO_CLIENTES
    server.listen()
    print(f"[LISTENING] Servidor backend a la escucha en {SERVER}:{PORT}")
    while True:
        conn, addr = server.accept()
        with LOCK_MONITORES:
            puede_conectar = NUMERO_CLIENTES < MAX_CONEXIONES
            if puede_conectar:
                NUMERO_CLIENTES += 1
                activos = NUMERO_CLIENTES
        if puede_conectar:
            thread = threading.Thread(target=handle_client, args=(conn, addr))
            thread.daemon = True
            thread.start()
            print(f"CLIENTES ACTIVOS: {activos}")
        else:
            print("OOppsss... DEMASIADAS CONEXIONES.")
            send("OOppsss... DEMASIADAS CONEXIONES.", conn)
            conn.close()


def handle_client(conn, addr):
    global NUMERO_CLIENTES
    connected = True
    id_registro = None
    id_cifrado = None  # estacion que ha demostrado tener su clave
    print(f"[NUEVA CONEXION] {addr} connected.")
    try:
        # Un saludo TLS empieza por el byte 0x16; el resto de clientes empieza por la cabecera numerica
        if conn.recv(1, socket.MSG_PEEK) == b"\x16":
            autenticar_ws(conn, addr)
            connected = False

        while connected:
            raw_len = recvall(conn, HEADER)
            if not raw_len:
                break
            msg_length = int(raw_len.decode(FORMAT).strip())
            raw_msg = recvall(conn, msg_length)
            if raw_msg is None:
                break
            msg = raw_msg.decode(FORMAT)

            if msg.startswith("ENC#"):
                ws_id = msg.split("#", 2)[1]
                clave = claves_ws.get(ws_id)
                try:
                    if not clave or id_cifrado not in (None, ws_id):
                        raise ValueError("sin clave")
                    msg = descifrar(msg, clave, "WS>C")
                    partes = msg.split("#")
                    if partes[0] not in ("REGISTRO_M", "STATUS_ENGINE") or partes[1] != ws_id:
                        raise ValueError("trama no permitida")
                except Exception:
                    error_cifrado(conn, ws_id, addr)
                    break
                id_cifrado = ws_id
            elif id_cifrado or "REGISTRO_M" in msg or "STATUS_ENGINE" in msg:
                print(f"[CIFRADO] Rechazada trama de estacion sin cifrar desde {addr[0]}")
                break

            if msg == FIN:
                connected = False

            elif "REGISTRO_M" in msg:
                partes = msg.split('#')
                if len(partes) == 3:
                    ID_ESTACION = partes[1]
                    LOCATION = partes[2]
                    print(f"Recibida trama registro - ID: {ID_ESTACION} | Location: {LOCATION}")
                    with LOCK_MONITORES:
                        clientes_monitores[ID_ESTACION] = conn
                    send_ws("STATUS#OK#Estacion registrada correctamente", conn, ID_ESTACION)
                    conn.settimeout(LATIDO_TIMEOUT)
                    conn.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)

                    id_registro = ID_ESTACION
                    insertar_WS(ID_ESTACION, LOCATION)
                    actualizar_estado_WS(ID_ESTACION, "AVAILABLE")
                    send_kafka("REGISTRO_ESTACION", ID_ESTACION, "AVAILABLE", LOCATION)
                else:
                    send_ws("STATUS#ERROR#Trama incorrecta", conn, id_cifrado)

            elif "REGISTRO_FO" in msg:
                partes = msg.split('#')
                if len(partes) == 2:
                    id_operario = partes[1]
                    print(f"[REGISTRO FO] Operario conectado: {id_operario}")
                    send("STATUS#OK#Operario registrado correctamente", conn)
                else:
                    send("STATUS#ERROR#Trama de registro FO incorrecta", conn)

            elif "STATUS_ENGINE" in msg:
                partes = msg.split('#')
                if len(partes) == 6:
                    id_estacion = partes[1]
                    estado_engine = partes[2]
                    accum_volume = partes[4]

                    actualizar_volumen_WS(id_estacion, accum_volume)
                    datos_ws = obtener_WS(id_estacion)
                    estado_actual = datos_ws[POS_STATUS] if datos_ws else "OFFLINE"

                    if estado_engine == "OK":
                        if estado_actual == "LEAK":
                            print("Arreglo avería")
                            actualizar_estado_WS(id_estacion, "AVAILABLE")
                            send_kafka("ARREGLADO_LEAK", id_estacion, "AVAILABLE")
                    elif estado_engine == "KO":
                        if estado_actual != "LEAK":
                            actualizar_estado_WS(id_estacion, "LEAK")
                            send_kafka("ALERTA_LEAK", id_estacion, "LEAK")
                elif len(partes) >= 2:
                    id_estacion = partes[1]
                    datos_ws = obtener_WS(id_estacion)
                    estado_actual = datos_ws[POS_STATUS] if datos_ws else "OFFLINE"
                    if estado_actual != "LEAK":
                        actualizar_estado_WS(id_estacion, "LEAK")
                        send_kafka("ALERTA_LEAK", id_estacion, "LEAK")

            elif msg.startswith("WEATHER#") or msg.startswith("WEATHER_ERR#"):
                partes = msg.split("#", 3)
                if partes[0] == "WEATHER" and len(partes) >= 3 and partes[2] in ("0", "1"):
                    send(aplicar_clima(partes[1], partes[2] == "1", partes[3] if len(partes) > 3 else ""), conn)
                elif partes[0] == "WEATHER_ERR" and len(partes) >= 3:
                    clima_error(partes[1], "#".join(partes[2:]))
                    send("STATUS#OK#Error registrado", conn)
                else:
                    send("STATUS#ERROR#Trama incorrecta", conn)

            elif "SOLENOID" in msg or "ACTIVATE" in msg or "DELETE" in msg or "REVOKE" in msg:
                print(f"[COMANDO UI] Recibido desde panel local: {msg}")
                partes = msg.split('#')
                respuesta = "STATUS#OK#Comando ejecutado"
                if partes[0] == "SOLENOID" and len(partes) == 3:
                    ws_id, accion = partes[1], partes[2]
                    with LOCK_MONITORES:
                        conn_ws = clientes_monitores.get(ws_id)
                    if accion == "OPEN" and ws_id in alertas_clima:
                        respuesta = f"STATUS#ERROR#La estacion {ws_id} tiene una alerta meteorologica activa ({alertas_clima.get(ws_id, '')})"
                    elif conn_ws:
                        send_ws(f"SOLENOID#{accion}", conn_ws, ws_id)
                        if accion == "OPEN":
                            actualizar_estado_WS(ws_id, "WATERING")
                        elif accion == "CLOSE":
                            actualizar_estado_WS(ws_id, "OUT_OF_SERVICE")
                    else:
                        respuesta = f"STATUS#ERROR#La estacion {ws_id} no esta conectada"
                elif partes[0] == "ACTIVATE" and len(partes) == 2:
                    ws_id = partes[1]
                    datos = obtener_WS(ws_id)
                    motivo = alertas_clima.get(ws_id)
                    if not datos:
                        respuesta = f"STATUS#ERROR#La estacion {ws_id} no existe"
                    elif ws_id not in clientes_monitores:
                        respuesta = f"STATUS#ERROR#La estacion {ws_id} no esta conectada"
                    elif motivo is not None:
                        if datos[POS_STATUS] == "WATERING":  # termina el riego y queda fuera de servicio
                            cerrar_valvula(ws_id)
                            actualizar_estado_WS(ws_id, "OUT_OF_SERVICE")
                            respuesta = "STATUS#OK#Riego finalizado. WS fuera de servicio por alerta meteorologica"
                        else:
                            respuesta = f"STATUS#ERROR#La estacion {ws_id} no puede activarse: alerta meteorologica activa ({motivo})"
                    else:
                        if datos[POS_STATUS] == "WATERING":
                            cerrar_valvula(ws_id)
                        actualizar_estado_WS(ws_id, "AVAILABLE")
                elif partes[0] == "REVOKE" and len(partes) == 2:
                    respuesta = revocar_claves(partes[1])
                elif partes[0] == "DELETE" and len(partes) == 2:
                    delete_WS(partes[1])
                else:
                    respuesta = "STATUS#ERROR#Trama incorrecta"
                send(respuesta, conn)

            elif "GET_ALL_WS" in msg:
                estaciones = obtener_todas_WS()
                with LOCK_MONITORES:
                    logs_actuales = list(historial_kafka)
                    historial_kafka.clear()

                conteo = {e: 0 for e in ESTADOS_VALIDOS}
                for est in estaciones:
                    if est[POS_STATUS] in conteo:
                        conteo[est[POS_STATUS]] += 1

                with LOCK_CLIMA:
                    alertas = dict(alertas_clima)
                resumen = {**conteo, "estaciones": estaciones, "logs_kafka": logs_actuales, "alertas": alertas}
                send(json.dumps(resumen), conn)

            elif msg.startswith("LIST_WS"):
                send(json.dumps({"estaciones": obtener_todas_WS()}), conn)

            elif msg.startswith("SOLICITUD_RIEGO"):
                partes = msg.split('#')
                if len(partes) == 3:
                    ws_id, operario = partes[1], partes[2]
                    print(f"[SOLICITUD RIEGO] {operario} pide riego en {ws_id}")
                    send(f"[{ws_id}] Verificando disponibilidad...", conn)

                    datos = obtener_WS(ws_id)
                    with LOCK_MONITORES:
                        conn_ws = clientes_monitores.get(ws_id)

                    if not datos:
                        send(f"[{ws_id}] Riego DENEGADO: la estación no existe", conn)
                    elif not conn_ws:
                        send(f"[{ws_id}] Riego DENEGADO: la estación no está conectada", conn)
                    elif ws_id in alertas_clima:
                        registrar_evento(f"Riego DENEGADO en {ws_id}: alerta meteorológica activa")
                        send(f"[{ws_id}] Riego DENEGADO: alerta meteorológica activa ({alertas_clima.get(ws_id, '')})", conn)
                    elif not check_irrigation(ws_id):
                        if datos[POS_STATUS] == "OUT_OF_SERVICE":
                            registrar_evento(f"WS {ws_id} no disponible. WS fuera de servicio.")
                            send(f"[{ws_id}] Riego DENEGADO: WS {ws_id} no disponible. WS fuera de servicio.", conn)
                        else:
                            send(f"[{ws_id}] Riego DENEGADO: estación no disponible ({datos[POS_STATUS]})", conn)
                    else:
                        send(f"[{ws_id}] Solicitando autorización a la estación...", conn)
                        send_ws("SOLENOID#OPEN", conn_ws, ws_id)
                        actualizar_estado_WS(ws_id, "WATERING")
                        send(f"[{ws_id}] Riego AUTORIZADO. Abriendo válvula", conn)
                else:
                    send("Solicitud de riego incorrecta", conn)

            else:
                print(f"He recibido del cliente [{addr}] el mensaje: {msg}")
                send(f"HOLA CLIENTE: He recibido tu mensaje: {msg} ", conn)

    except socket.timeout:
        print(f"[LATIDO PERDIDO] {addr} ({id_registro}) lleva más de {LATIDO_TIMEOUT}s sin enviar mensajes")
    except Exception as e:
        print(f"[ERROR CONEXION] {e}")

    finally:
        with LOCK_MONITORES:
            NUMERO_CLIENTES -= 1
            es_la_actual = bool(id_registro) and clientes_monitores.get(id_registro) is conn
            if es_la_actual:
                del clientes_monitores[id_registro]

        if es_la_actual:
            print(f"La estación {id_registro} se ha desconectado")
            actualizar_estado_WS(id_registro, "OFFLINE")
            send_kafka("DESCONEXION_MONITOR", id_registro, "OFFLINE")

    conn.close()


def check_irrigation(ID):
    datos_ws = obtener_WS(ID)
    if datos_ws and datos_ws[POS_STATUS] == "AVAILABLE":
        return True
    return False


if __name__ == "__main__":
    if len(TOKEN_SECRET) < 32 or not os.environ.get("TLS_CERT") or not os.environ.get("TLS_KEY"):
        sys.exit("[ERROR] Faltan las variables TOKEN_SECRET, TLS_CERT o TLS_KEY")
    contexto_tls = crear_contexto_tls()
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # permite reiniciar Central sin esperar
    server.bind(ADDR)
    
    print("Conectado central")
    estaciones = obtener_todas_WS()
    for estacion in estaciones:
        actualizar_estado_WS(estacion[POS_ID], "OFFLINE")
        print(f"Estación ID: {estacion[POS_ID]}, Ubicación: {estacion[POS_LOCATION]}, Volume: {estacion[POS_VOLUME]}, Status: {estacion[POS_STATUS]}")

    hilo_servidor = threading.Thread(target=start, daemon=True)
    hilo_servidor.start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("[SHUTDOWN] Servidor detenido.")