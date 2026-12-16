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

MSG_OPENWEATHER = "Imposible acceder al clima. Conexión con OpenWeather no disponible."


def consultar_clima(api_key, ciudad):
    """Devuelve (alerta, detalle). alerta es None si no se ha podido consultar."""
    if not api_key:
        return None, "API_KEY de OpenWeather no configurada."
    try:
        resp = requests.get(
            WEATHER_URL,
            params={"q": ciudad, "appid": api_key, "units": "metric"},
            timeout=8,
        )
    except requests.RequestException:
        return None, MSG_OPENWEATHER
    if resp.status_code == 401:
        return None, "API_KEY de OpenWeather no válida (HTTP 401)."
    if resp.status_code == 404:
        return None, f"Ciudad '{ciudad}' no encontrada en OpenWeather."
    if resp.status_code != 200:
        return None, f"Imposible acceder al clima de '{ciudad}' (HTTP {resp.status_code})."
    try:
        return is_alerta(resp.json())
    except ValueError:
        return None, MSG_OPENWEATHER


ultimos_avisos = {}     # ws -> ultimo mensaje de error mostrado en consola
errores_enviados = {}   # ws -> ultimo error comunicado a Central
api_caida = False


def avisar(ws_id, mensaje):
    """Escribe el error de una WS solo cuando cambia, para no tapar el menu."""
    if ultimos_avisos.get(ws_id) != mensaje:
        ultimos_avisos[ws_id] = mensaje
        print(f"\n{ws_id}: {mensaje}")


def llamar_api(config, lock, rutas, payload):
    """POST a API_Central. Devuelve (ok, detalle). Controla los avisos de caida y restauracion."""
    global api_caida
    with lock:
        base_url = config["api_central_url"].rstrip("/")
    for ruta in rutas:
        try:
            resp = requests.post(base_url + ruta, json=payload, timeout=8)
        except requests.RequestException:
            if not api_caida:
                api_caida = True
                print("\n[ERROR] API_Central no responde. Se reintentará en la siguiente consulta.")
            return False, "API_Central no responde"
        if api_caida:
            api_caida = False
            print("\n[INFO] Conexión con API_Central restablecida.")
        if resp.status_code in (200, 201, 204):
            return True, ""
        if resp.status_code != 404:
            try:
                texto = resp.json().get("error", resp.text)
            except ValueError:
                texto = resp.text
            return False, str(texto).strip()
    return False, f"ningún endpoint de API_Central respondió en {base_url}"


def enviar_estado(config, lock, ws_id, alerta, ciudad, motivo):
    """Se envia en cada consulta: asi Central se recupera sola si se reinicia o pierde el estado."""
    ok, detalle = llamar_api(
        config, lock,
        (f"/ws/{ws_id}/weather-alert", "/weather/alert"),
        {"ws_id": ws_id, "location": ciudad, "alert": alerta, "reason": motivo},
    )
    if ok:
        ultimos_avisos.pop(ws_id, None)
    elif detalle != "API_Central no responde":
        avisar(ws_id, f"Error de API_Central: {detalle}")
    return ok


def comunicar_error(config, lock, ws_id, mensaje):
    """Informa a Central (y por tanto al Front) de que no hay clima. mensaje vacio = restaurado."""
    if mensaje:
        if errores_enviados.get(ws_id) == mensaje:
            return
    elif ws_id not in errores_enviados:
        return
    ok, _ = llamar_api(config, lock, ("/weather/error",), {"ws_id": ws_id, "error": mensaje})
    if ok:
        if mensaje:
            errores_enviados[ws_id] = mensaje
        else:
            errores_enviados.pop(ws_id, None)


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
                comunicar_error(config, lock, ws_id, detalle)
                continue

            if ws_id in ultimos_avisos or ws_id in errores_enviados:
                if ws_id in errores_enviados:
                    print(f"\n[INFO] {ws_id}: clima de '{ciudad}' disponible de nuevo.")
                ultimos_avisos.pop(ws_id, None)
                comunicar_error(config, lock, ws_id, "")

            if not enviar_estado(config, lock, ws_id, alerta, ciudad, detalle):
                continue

            with lock:
                anterior = estados_alerta.get(ws_id)
                estados_alerta[ws_id] = (alerta, ciudad)
            if anterior != (alerta, ciudad):
                etiqueta = "ALERTA" if alerta else "CLIMA FAVORABLE"
                print(f"\n[{etiqueta}] {ws_id} ({ciudad}): {detalle}")

        stop_event.wait(INTERVALO)


def mostrar_menu(pause_event):
    estado = "PAUSADO" if pause_event.is_set() else "ACTIVO"
    print(f"\n--- CONTROL METEOROLÓGICO [{estado}] ---")
    print("1. Insertar/modificar ciudad de WS")
    print("2. Recargar ciudades")
    print("3. Cambiar API_KEY de OpenWeather o URL de API_Central")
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
            if ws_id.upper().startswith("WS") and ciudad:
                with lock:
                    ciudades[ws_id] = ciudad
                    estados_alerta.pop(ws_id, None)
                guardar_ciudades(ruta_archivo, ciudades, lock)
                print(f"{ws_id} -> '{ciudad}' actualizada en caliente.")
            else:
                print("Indica el ID de la WS (por ejemplo WS-08) y la ciudad.")

        elif op == "2":
            cargar_ciudades(ruta_archivo, ciudades, lock)
            with lock:
                estados_alerta.clear()

        elif op == "3":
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
    # Parametros por argumentos o, si no se indican, por variables de entorno (la API key no queda en el historial)
    api_key = (sys.argv[1].strip() if len(sys.argv) > 1 else "") or os.environ.get("OPENWEATHER_API_KEY", "")
    api_url = (sys.argv[2].strip() if len(sys.argv) > 2 else "") or os.environ.get("API_CENTRAL_URL", "")
    if not api_url:
        print("Uso: python WM_W.py <OPENWEATHER_API_KEY> <URL_API_CENTRAL> [ARCHIVO_JSON]")
        print("     (o define OPENWEATHER_API_KEY y API_CENTRAL_URL)")
        sys.exit(1)

    config = {
        "api_key": api_key,
        "api_central_url": api_url,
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
    except EOFError:  # sin terminal (docker sin -it): sigue consultando, solo sin menú
        print("Sin terminal: Weather sigue funcionando sin menú.")
        stop_event.wait()
    except KeyboardInterrupt:
        print("\nInterrumpido.")
        pause_event.clear()
        stop_event.set()

if __name__ == "__main__":
    main()