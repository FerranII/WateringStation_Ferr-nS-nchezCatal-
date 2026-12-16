import json
import os
import sys
import threading
import requests

WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"
INTERVALO = 4.0
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ARCHIVO_CIUDADES = os.path.join(BASE_DIR, "ws_locations.json")


#### JSON #########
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


def cargar_ciudades(ruta, ciudades, lock):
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
            if str(k).strip() and str(v).strip()
        }
        with lock:
            ciudades.clear()
            ciudades.update(formato)
        print(f"Cargadas {len(formato)} ciudades desde '{ruta}'.")
    except Exception as e:
        print(f"Error al leer '{ruta}': {e}")


def guardar_ciudades(ruta, ciudades, lock):
    try:
        with lock:
            copia = dict(ciudades)
        with open(ruta, "w", encoding="utf-8") as f:
            json.dump(copia, f, indent=2, ensure_ascii=False)
    except Exception as e:
        print(f"Error al guardar '{ruta}': {e}")


def sincronizar_estaciones_get(ruta_archivo, config, ciudades, lock):
    with lock:
        base_url = config["api_central_url"].rstrip("/")

    for ruta in ("/ws", "/stations"):
        url = f"{base_url}{ruta}"
        try:
            resp = requests.get(url, timeout=6)
            if resp.status_code == 404:
                continue
            if resp.status_code != 200:
                print(f"[GET ESTACIONES] Respuesta {resp.status_code} en {url}. Se mantienen las ciudades actuales.")
                return

            data = resp.json()
            # Soporta tanto lista de dicts/strings como dict {"WS-01": "Ciudad"}
            nuevas = {}
            if isinstance(data, dict):
                raw_items = data.get("stations") if isinstance(data.get("stations"), (dict, list)) else data
                if isinstance(raw_items, dict):
                    for k, v in raw_items.items():
                        ws_id = str(k).strip()
                        if ws_id:
                            ciudad = v.get("location") or v.get("ciudad") if isinstance(v, dict) else v
                            nuevas[ws_id] = str(ciudad).strip() if ciudad else ciudades.get(ws_id, "")
                elif isinstance(raw_items, list):
                    for item in raw_items:
                        if isinstance(item, dict):
                            ws_id = str(item.get("id") or item.get("ws_id") or "").strip()
                            ciudad = str(item.get("location") or item.get("ciudad") or "").strip()
                            if ws_id:
                                nuevas[ws_id] = ciudad or ciudades.get(ws_id, "")
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        ws_id = str(item.get("id") or item.get("ws_id") or "").strip()
                        ciudad = str(item.get("location") or item.get("ciudad") or "").strip()
                        if ws_id:
                            nuevas[ws_id] = ciudad or ciudades.get(ws_id, "")

            if nuevas:
                with lock:
                    for ws_id, ciudad in nuevas.items():
                        if ciudad:
                            ciudades[ws_id] = ciudad
                        elif ws_id not in ciudades:
                            ciudades[ws_id] = ""
                guardar_ciudades(ruta_archivo, ciudades, lock)
                print(f"[GET ESTACIONES] Sincronizadas {len(nuevas)} estaciones desde {url}.")
            else:
                print(f"[GET ESTACIONES] {url} respondió sin estaciones nuevas.")
            return
        except requests.RequestException as e:
            print(f"[GET ESTACIONES] No se pudo consultar {url}: {e}")
            return
        except ValueError:
            print(f"[GET ESTACIONES] Respuesta no JSON en {url}.")
            return

    print(f"[GET ESTACIONES] Ningún endpoint GET (/ws, /stations) disponible en {base_url}. Continuando con locales.")


######## CLIMA ##################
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

    if mensaje:
        return True, ", ".join(mensaje)
    return False, f"clima favorable ({temp} ºC)"


def consultar_clima(api_key, ciudad):
    if not api_key or not ciudad:
        return None, "API_KEY o ciudad no configurada"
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
                return
            if resp.status_code != 404:
                print(f"Error de API_Central ({resp.status_code}) en {url}: {resp.text}")
                return
        except requests.RequestException as e:
            print(f"No se pudo conectar con API_Central ({url}): {e}")
            return

    print(f"Ningún endpoint de alerta respondió correctamente en {base_url}.")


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
                print(f"{ws_id} ({ciudad}): {detalle}")
                continue

            with lock:
                anterior = estados_alerta.get(ws_id)
                cambio = anterior is not alerta
                if cambio:
                    estados_alerta[ws_id] = alerta

            if cambio and (alerta or anterior is True):
                enviar_alerta(config, lock, ws_id, alerta, ciudad, detalle)

        stop_event.wait(INTERVALO)


def mostrar_menu(pause_event):
    estado = "PAUSADO" if pause_event.is_set() else "ACTIVO"
    print(f"\n--- CONTROL METEOROLÓGICO [{estado}] ---")
    print("1. Insertar/modificar ciudad de WS")
    print("2. Consultar estaciones (GET)")
    print("3. Recargar ciudades desde archivo")
    print("4. Cambiar API_KEY de OpenWeather o URL de API_Central")
    print("k. Pausar / reanudar consultas")
    print("q. Salir")


def menu(ruta_archivo, config, ciudades, estados_alerta, lock, stop_event, pause_event):
    while not stop_event.is_set():
        mostrar_menu(pause_event)
        try:
            op = input("Opción: ").strip()
        except EOFError:
            continue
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

        elif op == "2":
            sincronizar_estaciones_get(ruta_archivo, config, ciudades, lock)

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
    sincronizar_estaciones_get(ruta_archivo, config, ciudades, lock)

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