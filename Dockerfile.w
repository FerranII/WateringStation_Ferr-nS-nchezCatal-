# WM_W (consulta del clima). Se ejecuta en el PC 1.
FROM python:3.10-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1

RUN pip install --no-cache-dir requests

COPY WM_W/WM_W.py WM_W/ws_locations.json WM_W/

# Parametros por variables de entorno (tambien se pueden cambiar desde el menu):
#   API_CENTRAL_URL (obligatoria)  y  OPENWEATHER_API_KEY
# Las ciudades estan en WM_W/ws_locations.json; se monta como volumen para conservar los cambios.
CMD ["python", "-u", "WM_W/WM_W.py"]
