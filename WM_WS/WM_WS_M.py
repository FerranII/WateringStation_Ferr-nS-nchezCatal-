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

REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://centerbeam.proxy.rlwy.net:15952")
def connect_to_registry(ws_id, location):
    url = f"{REGISTRY_URL.rstrip('/')}/ws_registry"
    payload = {"id": ws_id, "location": location}

    try:
        resp = requests.post(url, json=payload, timeout=10)
        data = resp.json() if resp.content else {}

        if resp.status_code == 409:
            check = requests.get(f"{url}/{ws_id}", timeout=10)
            check_data = check.json() if check.content else {}
            if check.status_code == 200 and check_data.get("ok") and check_data.get("estaciones"):
                print(f"[REGISTRY] Estación '{ws_id}' ya registrada previamente.")
                return True
        if resp.status_code in (200, 201) and data.get("ok"):
            print(f"[REGISTRY] Estación '{ws_id}' registrada correctamente.")
            return True

        print(f"[REGISTRY ERROR] Respuesta {resp.status_code}: {data}")
        return False

    except requests.RequestException as e:
        print(f"[REGISTRY ERROR] No se pudo conectar a {url}: {e}")
        return False
    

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
    
    #Registry
    if not connect_to_registry(ID_ESTACION, UBICACION):
        print("[ERROR CRÍTICO] No se pudo registrar/verificar la estación en WM_Registry.")
        sys.exit(1)
        
    print(f"[INFO] Estación '{ID_ESTACION}' verificada en WM_Registry.")
        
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
