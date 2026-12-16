import json
import os
import sys
import threading
import requests

WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
INTERVALO = 4.0
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ARCHIVO_CIUDADES = os.path.join(BASE_DIR, "ws_locations.json")

####JSON#########
def inicializar_archivo(ruta, ciudades, lock):
    if not os.path.exists(ruta):
        try:
            with open(ruta, "w", encoding="utf-8") as f:
                json.dump({}, f, indent=2, ensure_ascii=False)
            print(f"Creado archivo '{ruta}'.")
        except Exception as e:
            print(f"Error al crear '{ruta}': {e}")
        return
    cargar_ciudades(ruta, ciudades, lock)


def cargar_ciudades(ruta, ciudades, lock): #Leemos JSON y actualizamos ciudades
    if not os.path.exists(ruta):
        inicializar_archivo(ruta, ciudades, lock)
        return
    try:
        with open(ruta, "r", encoding="utf-8") as f:
            datos = json.load(f)
        if not isinstance(datos, dict):
            print("El JSON debe ser un diccionario {'WS_1': 'Ciudad'}.")
            return
        formato = {
            str(k).strip(): str(v).strip()
            for k, v in datos.items()
            if isinstance(v, str) and str(k).strip().upper().startswith("WS") and v.strip()
        }
        with lock:
            ciudades.clear()
            ciudades.update(formato)
        print(f"Cargadas {len(formato)} ciudades desde '{ruta}'.")
    except Exception as e:
        print(f"Error al leer '{ruta}': {e}")


def guardar_ciudades(ruta, ciudades, lock): #Guardamos en JSON
    try:
        with lock:
            copia = dict(ciudades)
        with open(ruta, "w", encoding="utf-8") as f:
            json.dump(copia, f, indent=2, ensure_ascii=False)
    except Exception as e:
        print(f"Error al guardar '{ruta}': {e}")

########CLIMA##################
def is_alerta(datos):
    temp = (datos.get("main") or {}).get("temp")
    mensaje = []

    if isinstance(temp, (int, float)) and temp < 0.0:
        mensaje.append(f"temperatura bajo 0 ºC ({temp} ºC)")

    for cond in datos.get("weather") or []:
        texto = f"{cond.get('main', '')} {cond.get('description', '')}".lower()
        if any(p in texto for p in ("rain", "drizzle", "thunderstorm", "lluvia", "llovizna", "tormenta")):
            mensaje.append(f"lluvia ({cond.get('description') or cond.get('main')})")
            break

    if mensaje: return True, ", ".join(mensaje)
    return False, f"clima favorable ({temp} ºC)"

def consultar_clima(api_key, ciudad):
    if not api_key:
        return None, "API_KEY de OpenWeather no configurada"
    try:
        resp = requests.get(
            WEATHER_URL,
            params={"q": ciudad, "appid": api_key, "units": "metric"},
            timeout=8,
        )
        if resp.status_code != 200:
            return None, f"Imposible acceder al clima de '{ciudad}' (HTTP {resp.status_code})."
        return is_alerta(resp.json())
    except requests.RequestException:
        return None, "Imposible acceder al clima. Conexión con OpenWeather no disponible"

ultimos_avisos = {}


def avisar(ws_id, mensaje):
    """Escribe el error de una WS solo cuando cambia, para no tapar el menú."""
    if ultimos_avisos.get(ws_id) != mensaje:
        ultimos_avisos[ws_id] = mensaje
        print(f"\n{ws_id}: {mensaje}")


def enviar_alerta(config, lock, ws_id, alerta, ciudad, motivo):
    with lock:
        base_url = config["api_central_url"].rstrip("/")

    payload = {
        "ws_id": ws_id,
        "location": ciudad,
        "alert": alerta,
        "reason": motivo,
    }

    for url in (f"{base_url}/ws/{ws_id}/weather-alert", f"{base_url}/weather/alert"):
        try:
            resp = requests.post(url, json=payload, timeout=8)
            if resp.status_code in (200, 201, 204):
                tipo = "ALERTA" if alerta else "CANCELACIÓN"
                print(f"[{tipo}] {ws_id} ({ciudad}): {motivo}")
                ultimos_avisos.pop(ws_id, None)
                return True
            if resp.status_code != 404:
                avisar(ws_id, f"Error de API_Central ({resp.status_code}): {resp.text.strip()}")
                return False
        except requests.RequestException as e:
            avisar(ws_id, f"No se pudo conectar con API_Central ({url})")
            return False

    avisar(ws_id, f"Ningún endpoint de alerta respondió correctamente en {base_url}.")
    return False


def bucle_clima(config, ciudades, estados_alerta, lock, stop_event, pause_event):
    while not stop_event.is_set():
        if pause_event.is_set():
            stop_event.wait(0.5)
            continue

        with lock:
            api_key = config["api_key"]
            instantanea = list(ciudades.items())

        for ws_id, ciudad in instantanea:
            if stop_event.is_set() or pause_event.is_set():
                break

            alerta, detalle = consultar_clima(api_key, ciudad)
            if alerta is None:
                avisar(ws_id, f"({ciudad}) {detalle}")
                continue

            with lock:
                anterior = estados_alerta.get(ws_id)
                cambio = anterior is not alerta

            if cambio and (alerta or anterior is True):
                if not enviar_alerta(config, lock, ws_id, alerta, ciudad, detalle):
                    continue  # no se guarda el estado: se reintenta en la siguiente vuelta
            with lock:
                estados_alerta[ws_id] = alerta

        stop_event.wait(INTERVALO)


def mostrar_menu(pause_event):
    estado = "PAUSADO" if pause_event.is_set() else "ACTIVO"
    print(f"\n--- CONTROL METEOROLÓGICO [{estado}] ---")
    print("1. Insertar/modificar ciudad de WS")
    print("3. Recargar ciudades desde archivo")
    print("4. Cambiar API_KEY de OpenWeather o URL de API_Central")
    print("k. Pausar / reanudar consultas")
    print("q. Salir")


def menu(ruta_archivo, config, ciudades, estados_alerta, lock, stop_event, pause_event):
    while not stop_event.is_set():
        mostrar_menu(pause_event)
        op = input("Opción: ").strip()
        op_low = op.lower()

        if op == "1":
            ws_id = input("ID de la WS: ").strip()
            ciudad = input("Ciudad: ").strip()
            if ws_id and ciudad:
                with lock:
                    ciudades[ws_id] = ciudad
                    estados_alerta.pop(ws_id, None)
                guardar_ciudades(ruta_archivo, ciudades, lock)
                print(f"{ws_id} -> '{ciudad}' actualizada en caliente.")
            else:
                print("ID y ciudad obligatorios.")

        elif op == "3":
            cargar_ciudades(ruta_archivo, ciudades, lock)
            with lock:
                estados_alerta.clear()

        elif op == "4":
            nueva_key = input("Nueva API_KEY (Enter para mantener): ").strip()
            nueva_url = input("Nueva URL API_Central (Enter para mantener): ").strip()
            with lock:
                if nueva_key:
                    config["api_key"] = nueva_key
                if nueva_url:
                    config["api_central_url"] = nueva_url
                estados_alerta.clear()
            print("Configuración actualizada.")

        elif op_low == "k":
            if pause_event.is_set():
                pause_event.clear()
                print("Consultas REANUDADAS.")
            else:
                pause_event.set()
                print("Consultas PAUSADAS.")

        elif op_low == "q":
            print("Saliendo...")
            pause_event.clear()
            stop_event.set()
            break

        else:
            print("Opción no válida.")


def main():
    if len(sys.argv) < 3:
        print("Uso: python WM_W.py <OPENWEATHER_API_KEY> <URL_API_CENTRAL> [ARCHIVO_JSON]")
        sys.exit(1)

    config = {
        "api_key": sys.argv[1].strip(),
        "api_central_url": sys.argv[2].strip(),
    }
    ruta_archivo = (
        os.path.join(BASE_DIR, os.path.basename(sys.argv[3].strip()))
        if len(sys.argv) >= 4 and sys.argv[3].strip()
        else ARCHIVO_CIUDADES
    )

    ciudades = {}
    estados_alerta = {}
    lock = threading.Lock()
    stop_event = threading.Event()
    pause_event = threading.Event()

    inicializar_archivo(ruta_archivo, ciudades, lock)

    hilo = threading.Thread(
        target=bucle_clima,
        args=(config, ciudades, estados_alerta, lock, stop_event, pause_event),
        daemon=True,
    )
    hilo.start()

    try:
        menu(ruta_archivo, config, ciudades, estados_alerta, lock, stop_event, pause_event)
    except KeyboardInterrupt:
        print("\nInterrumpido.")
        pause_event.clear()
        stop_event.set()

if __name__ == "__main__":
    main()