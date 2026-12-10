import os
import socket
import sys
import time
import threading
import requests

HEADER = 64
SERVER = "0.0.0.0"
FORMAT = 'utf-8'
FIN = "FIN"
INIT = "INIT"

def send(msg, client):
    message = msg.encode(FORMAT)
    msg_length = len(message)
    send_length = str(msg_length).encode(FORMAT)
    send_length += b' ' * (HEADER - len(send_length))
    client.send(send_length)
    client.send(message)
def recv_msg(client):
    msg_length = client.recv(HEADER).decode(FORMAT)
    if msg_length:
        msg_length = int(msg_length.strip())
        return client.recv(msg_length).decode(FORMAT)
    return ""

def conect_to_registry(ws_id, ubicacion, registry_url, accion, verify_ssl=False, auth_token=None,):
    if not registry_url:
        print("[REGISTRY ERROR] No hay URL de WM_Registry")
        return None
    headers = {"Content-Type": "application/json"}
    if auth_token:
        headers["Authorization"] = f"Bearer {auth_token}"
        
    accion = accion.lower().strip()
    try:
        if accion == "alta":
            payload = {
                "id": ws_id,
                "location": ubicacion,
            }
            resp = requests.post(
                f"{registry_url}/ws",
                json=payload,
                headers=headers,
                verify=verify_ssl,
                timeout=5,
            )
        elif accion == "baja":
            resp = requests.delete(
                f"{registry_url}/ws/{ws_id}",
                headers=headers,
                verify=verify_ssl,
                timeout=5,
            )
        elif accion == "estado":
            resp = requests.get(
                f"{registry_url}/ws/{ws_id}",
                headers=headers,
                verify=verify_ssl,
                timeout=5,
            )
        else:
            print(f"[REGISTRY ERROR] Acción no válida: {accion}")
            return None

        resp.raise_for_status()
        data = resp.json() if resp.content else {}

        credenciales = (
            data.get("credenciales")
            or data.get("credentials")
            or data.get("token")
            or data.get("api_key")
            or data.get("clave")
        )
        print(f"[REGISTRY OK] Acción '{accion}' completada para {ws_id} (HTTP {resp.status_code}).")
        return {
            "status_code": resp.status_code,
            "credenciales": credenciales,
            "data": data,
        }

    except requests.exceptions.SSLError as e:
        print(f"[REGISTRY SSL ERROR] Fallo en el canal seguro con {registry_url}: {e}")
    except requests.exceptions.RequestException as e:
        print(f"[REGISTRY ERROR] No se pudo comunicar con WM_Registry ({registry_url}): {e}")
    except ValueError as e:
        print(f"[REGISTRY ERROR] Respuesta no válida (no es JSON): {e}")

    return None

def check_engine(client_engine, client_central):
    try:
        while True:
            msg = "Health-Check"
            
            send(msg, client_engine)
            print(f"[MONITOR] Enviado al Engine: {msg}")
            msg_length = client_engine.recv(HEADER).decode(FORMAT)
            if msg_length:
                msg_length = int(msg_length.strip())
                msg_engine = client_engine.recv(msg_length).decode(FORMAT)
                print(f"[MONITOR] Datos recibidos del Engine: {msg_engine}")
                
                trama_Health_Central = None
                partes = msg_engine.split("#")
                if "HEALTH_UPDATE" in msg_engine:
                    datos_engine = "#".join(partes[1:])
                    trama_Health_Central = f"STATUS_ENGINE#{ID_ESTACION}#{datos_engine}"
                
                if trama_Health_Central: send(trama_Health_Central, client_central)
            time.sleep(1.0)
            
    except Exception as e:
        print(f"[MONITOR ERROR] Conexión interrumpida con el Engine o Central: {e}")
        try:
            trama_Averia_Central = f"STATUS_ENGINE#{ID_ESTACION}#LEAK"
            send(trama_Averia_Central, client_central)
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
                msg_central = client_central.recv(msg_length).decode(FORMAT)
                
                if "SOLENOID" in msg_central:
                    print("recibido desde central")
                    send(msg_central, client_engine)
            else:
                break
    except Exception as e:
        print(f"[MONITOR] Conexión cerrada con la Central: {e}")
    
########## MAIN ##########
#Formato: <PORT_WS> <IP_CENTRAL> <PORT_CENTRAL> <ID_ESTACION> <UBICACION> 
if  (len(sys.argv) == 6):
    PORT_WS = int(sys.argv[1])
    IP_CENTRAL = sys.argv[2]
    PORT_CENTRAL = int(sys.argv[3])
    ID_ESTACION = sys.argv[4]
    UBICACION = sys.argv[5]
    
    try: #Central
        ADDR_CENTRAL = (IP_CENTRAL, PORT_CENTRAL)
        client_central = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_central.connect(ADDR_CENTRAL)
        
        tramaRegistroCentral = f"REGISTRO_M#{ID_ESTACION}#{UBICACION}"
        send(tramaRegistroCentral, client_central)
        
        respuestaCentral = recv_msg(client_central)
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
    
    
    try: #Engine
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
            if tecla.strip().lower() == 'k': break
    except Exception as e:
        print(f"[MONITOR] Error en la entrada: {e}")
    finally:
        client_central.close()
        client_engine.close()
else:
    print ("Oops!. Parece que algo falló. Necesito estos argumentos: <PORT_WS> <IP_CENTRAL> <PORT_CENTRAL> <ID_ESTACION> <UBICACION> ")
