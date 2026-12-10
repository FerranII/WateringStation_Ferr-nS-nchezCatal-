import os
import socket
import sys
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

###########REQUESTS HTTP##########
#Get de todas
@app.route("/ws", methods=["GET"])
def obtener_estaciones():
    

#Get de estación por ID
@app.route("/ws/<ws_id>", methods=["GET"])
def obtener_estacion(ws_id):
    

#POST de nueva estación
@app.route("/ws", methods=["POST"])
def registrar_estacion():
    

#DELETE de estación por ID
@app.route("/ws/<ws_id>", methods=["DELETE"])
def eliminar_estacion(ws_id):


def handle_client(conn, addr):
    print(f"[NUEVA CONEXIÓN] Conectado desde {addr}")
  
    connected = True
    while connected:
        msg_length = conn.recv(HEADER).decode(FORMAT)
        if msg_length:
            msg_length = int(msg_length)
            msg = conn.recv(msg_length).decode(FORMAT)
            if msg == FIN:
                connected = False
            elif "REGISTRO" in msg:
                partes = msg.split('#')
                if(len(partes) == 2):
                    ID_ESTACION = partes[1]
                    print("Recibida la trama del cliente")
                    print("ID_ESTACION -> "+ID_ESTACION)
                    send("STATUS#OK#Estacion conectada a Engine correctamente", conn)
                continue    
                    
            elif msg == "Health-Check":
                trama_salud = health_check(msg)
                if trama_salud:
                    send(trama_salud, conn)
                else:
                    send("HEALTH_UPDATE#KO#0.0#0.0#False", conn)
                continue
            
            elif "SOLENOID" in msg:
                if "OPEN" in msg:
                    print("opened solenoid")
                    solenoid_valve = True
                else:
                    print("closed solenoid") 
                    solenoid_valve = False
                continue
            
            print(f" He recibido del cliente [{addr}] el mensaje: {msg}")
            conn.send(f"HOLA CLIENTE: He recibido tu mensaje: {msg} ".encode(FORMAT))
        else:
            break
    print("ADIOS. TE ESPERO EN OTRA OCASION")
    conn.close()
    
########## MAIN ##########
if __name__ == "__main__":
    # host="0.0.0.0" permite recibir peticiones desde otros ordenadores o servicios en la red
    app.run(host="0.0.0.0", port=5000, debug=True)