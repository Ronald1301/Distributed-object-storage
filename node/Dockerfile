FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DATA_DIR=/data

WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app

# Se ejecuta como root para poder usar el socket de Docker montado
# (crear/parar nodos desde la CLI o la interfaz, DOCKER_ADMIN=1).
# Sin esa función: DOCKER_ADMIN=0 y `--user 1000` funcionan igual.
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 9000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "9000", "--no-access-log"]
