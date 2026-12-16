import base64
import os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


def cargar_clave(clave_b64):
    clave = base64.b64decode(clave_b64, validate=True)
    if len(clave) != 32:
        raise ValueError("La clave debe tener 32 bytes (AES-256)")
    return clave

def cifrar(texto, clave, ws_id, sentido):
    nonce = os.urandom(12)
    cifrado = AESGCM(clave).encrypt(nonce, texto.encode("utf-8"), f"{ws_id}|{sentido}".encode())
    return f"ENC#{ws_id}#{base64.b64encode(nonce + cifrado).decode('ascii')}"

def descifrar(trama, clave, sentido):
    etiqueta, ws_id, datos = trama.split("#", 2)
    if etiqueta != "ENC":
        raise ValueError("Trama sin cifrar")
    datos = base64.b64decode(datos, validate=True)
    return AESGCM(clave).decrypt(datos[:12], datos[12:], f"{ws_id}|{sentido}".encode()).decode("utf-8")
