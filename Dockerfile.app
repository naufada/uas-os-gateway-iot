FROM python:3.14-slim

WORKDIR /app

RUN pip install --no-cache-dir paho-mqtt==2.1.0

COPY api.py mqtt_bridge.py ./

RUN useradd --system --uid 10001 appuser

USER appuser

CMD ["python", "api.py"]
