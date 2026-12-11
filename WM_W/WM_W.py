import json
import os
import sys
import threading
import time
import requests

WEATHER_CALL = "https://api.openweathermap.org/data/2.5/weather?q={city}&appid={api_key}&units=metric"
INTERVALO = 4.0
DEFAULT_LOCATIONS_FILE = "ws_locations.json"


class WeatherControlOffice:
    def __init__(
        self,
        api_key: str,
        api_central_url: str,
        locations_file: str = DEFAULT_LOCATIONS_FILE,
        verify_ssl: bool = False,
    ):
        self.api_key = api_key
        self.api_central_url = api_central_url.rstrip("/")
        self.locations_file = locations_file
        self.verify_ssl = verify_ssl

        self.lock = threading.Lock()
        # Estructura: { "WS_1": "Madrid", "WS_2": "Teruel" }
        self.ws_locations: dict[str, str] = {}
        # Estado actual de alerta por WS: { "WS_1": True/False }
        self.alert_active: dict[str, bool] = {}
        self.stop_event = threading.Event()

        self.load_locations()

    def load_locations(self) -> None:
        """Carga el mapeo {ws_id: ciudad} desde un archivo JSON si existe."""
        if os.path.exists(self.locations_file):
            try:
                with open(self.locations_file, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    with self.lock:
                        self.ws_locations = {
                            str(k).strip(): str(v).strip()
                            for k, v in data.items()
                            if str(k).strip() and str(v).strip()
                        }
                    print(f"[WM_W] Cargadas {len(self.ws_locations)} localizaciones desde '{self.locations_file}'.")
                    return
            except Exception as e:
                print(f"[WM_W ERROR] No se pudo leer '{self.locations_file}': {e}")

        # Archivo inicial de ejemplo si no existe
        with self.lock:
            if not self.ws_locations:
                self.ws_locations = {}
        self.save_locations()

    def save_locations(self) -> None:
        """Guarda el mapeo actual {ws_id: ciudad} en disco."""
        try:
            with self.lock:
                snapshot = dict(self.ws_locations)
            with open(self.locations_file, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, indent=2, ensure_ascii=False)
        except Exception as e:
            print(f"[WM_W ERROR] No se pudo guardar '{self.locations_file}': {e}")

    def set_ws_location(self, ws_id: str, ciudad: str) -> None:
        """Añade o modifica la ciudad de una WS en caliente y resetea su estado previo."""
        ws_id = ws_id.strip()
        ciudad = ciudad.strip()
        if not ws_id or not ciudad:
            print("[WM_W] ID de WS o ciudad no válidos.")
            return

        with self.lock:
            self.ws_locations[ws_id] = ciudad
            # Si cambia la ciudad, reevaluamos limpio en el siguiente ciclo
            self.alert_active.pop(ws_id, None)

        self.save_locations()
        print(f"[WM_W] Actualizada {ws_id} -> '{ciudad}' (sin necesidad de reiniciar).")

    def remove_ws_location(self, ws_id: str) -> None:
        """Elimina una WS del seguimiento meteorológico."""
        ws_id = ws_id.strip()
        with self.lock:
            existed = self.ws_locations.pop(ws_id, None) is not None
            self.alert_active.pop(ws_id, None)
        if existed:
            self.save_locations()
            print(f"[WM_W] Eliminada {ws_id} de la monitorización climática.")
        else:
            print(f"[WM_W] No se encontró {ws_id}.")

    def fetch_weather(self, ciudad: str) -> tuple[bool, str, dict | None]:
        """
        Consulta OpenWeather (Current weather data) en grados Celsius.
        Devuelve: (hay_alerta, motivo, raw_json)
        """
        params = {
            "q": ciudad,
            "appid": self.api_key,
            "units": "metric",
            "lang": "es",
        }
        resp = requests.get(
            self.WEATHER_CALL.format(city=ciudad, api_key=self.api_key),
            params=params,
            verify=self.verify_ssl,
            timeout=5,
        )
        resp.raise_for_status()
        data = resp.json()

        main = data.get("main", {})
        temp = main.get("temp")
        weather_list = data.get("weather", [])
        weather_main = [
            str(item.get("main", "")).lower()
            for item in weather_list
            if isinstance(item, dict)
        ]
        has_rain_field = "rain" in data and bool(data["rain"])
        has_rain_cond = any(
            cond in ("rain", "drizzle", "thunderstorm") for cond in weather_main
        )
        is_freezing = isinstance(temp, (int, float)) and temp < 0.0

        motivos = []
        if is_freezing:
            motivos.append(f"helada/temperatura bajo 0°C ({temp}°C)")
        if has_rain_field or has_rain_cond:
            motivos.append("lluvia")

        hay_alerta = bool(motivos)
        motivo = " y ".join(motivos) if motivos else f"condiciones favorables ({temp}°C)"
        return hay_alerta, motivo, data

    def notify_central(self, ws_id: str, ciudad: str, alert: bool, motivo: str) -> bool:
        """
        Notifica a WM_Central a través de API_Central una alerta o su cancelación.
        Ajusta la ruta/payload si tu API_Central usa otro path concreto.
        """
        payload = {
            "ws_id": ws_id,
            "location": ciudad,
            "alert": alert,
            "reason": motivo,
        }
        try:
            # Ejemplo: POST /api/weather/alert (o /weather)
            resp = requests.post(
                f"{self.api_central_url}/weather/alert",
                json=payload,
                verify=self.verify_ssl,
                timeout=5,
            )
            resp.raise_for_status()
            estado_txt = "ALERTA ACTIVADA" if alert else "ALERTA CANCELADA"
            print(f"[WM_W -> CENTRAL] {estado_txt} para {ws_id} ({ciudad}): {motivo} [HTTP {resp.status_code}]")
            return True
        except requests.exceptions.RequestException as e:
            print(f"[WM_W ERROR] Fallo al notificar a API_Central ({ws_id}): {e}")
            return False

    def poll_once(self) -> None:
        """Consulta el clima de todas las WS configuradas y gestiona alertas."""
        with self.lock:
            items = list(self.ws_locations.items())

        for ws_id, ciudad in items:
            try:
                hay_alerta, motivo, _ = self.fetch_weather(ciudad)
            except requests.exceptions.RequestException as e:
                print(f"[OPENWEATHER ERROR] {ws_id} ({ciudad}): {e}")
                continue
            except Exception as e:
                print(f"[WM_W ERROR] Procesando clima de {ws_id} ({ciudad}): {e}")
                continue

            with self.lock:
                prev_alert = self.alert_active.get(ws_id)

            # Notifica en el primer ciclo o cuando cambia el estado de alerta
            if prev_alert is None or prev_alert != hay_alerta:
                ok = self.notify_central(ws_id, ciudad, hay_alerta, motivo)
                if ok:
                    with self.lock:
                        self.alert_active[ws_id] = hay_alerta
            else:
                estado = "ALERTA" if hay_alerta else "OK"
                print(f"[WM_W] {ws_id} | {ciudad}: {estado} ({motivo})")

    def loop_consulta(self) -> None:
        """Bucle periódico cada 4 segundos."""
        while not self.stop_event.is_set():
            self.poll_once()
            self.stop_event.wait(INTERVALO)

    def print_menu(self) -> None:
        print("\n=== WEATHER CONTROL OFFICE (WM_W) - MENÚ ===")
        print("1. Añadir / modificar ciudad de una WS")
        print("2. Eliminar una WS")
        print("3. Ver WS y ciudades actuales")
        print("4. Recargar archivo de ciudades en caliente")
        print("5. Forzar consulta inmediata a OpenWeather")
        print("0. Salir")

    def menu_interactivo(self) -> None:
        while not self.stop_event.is_set():
            self.print_menu()
            opcion = input("Selecciona una opción: ").strip()

            if opcion == "1":
                ws_id = input("ID de la WS (ej. WS_1): ").strip()
                ciudad = input("Ciudad (ej. Madrid,ES o Alicante): ").strip()
                self.set_ws_location(ws_id, ciudad)
            elif opcion == "2":
                ws_id = input("ID de la WS a eliminar: ").strip()
                self.remove_ws_location(ws_id)
            elif opcion == "3":
                with self.lock:
                    actuales = dict(self.ws_locations)
                    alertas = dict(self.alert_active)
                if not actuales:
                    print("[WM_W] No hay estaciones configuradas.")
                else:
                    for ws_id, ciudad in actuales.items():
                        st = alertas.get(ws_id)
                        st_txt = "ALERTA" if st is True else ("NORMAL" if st is False else "PENDIENTE")
                        print(f"  - {ws_id}: {ciudad} [{st_txt}]")
            elif opcion == "4":
                self.load_locations()
                with self.lock:
                    self.alert_active.clear()
            elif opcion == "5":
                print("[WM_W] Ejecutando consulta inmediata...")
                self.poll_once()
            elif opcion == "0":
                print("[WM_W] Deteniendo Weather Control Office...")
                self.stop_event.set()
                break
            else:
                print("[WM_W] Opción no válida.")


def main() -> None:
    # Formato: <OPENWEATHER_API_KEY> <URL_API_CENTRAL> [ARCHIVO_CIUDADES]
    if len(sys.argv) not in (3, 4):
        print(
            "Uso: python WM_W.py <OPENWEATHER_API_KEY> <URL_API_CENTRAL> [ARCHIVO_CIUDADES]\n"
            "Ejemplo: python WM_W.py abc123apikey http://localhost:8000 ws_locations.json"
        )
        sys.exit(1)

    api_key = sys.argv[1].strip()
    api_central_url = sys.argv[2].strip()
    locations_file = sys.argv[3].strip() if len(sys.argv) == 4 else DEFAULT_LOCATIONS_FILE

    wco = WeatherControlOffice(
        api_key=api_key,
        api_central_url=api_central_url,
        locations_file=locations_file,
    )

    hilo_clima = threading.Thread(target=wco.loop_consulta, daemon=True)
    hilo_clima.start()

    try:
        wco.menu_interactivo()
    except KeyboardInterrupt:
        print("\n[WM_W] Interrumpido por usuario.")
        wco.stop_event.set()


if __name__ == "__main__":
    main()