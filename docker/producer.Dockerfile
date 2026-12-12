FROM python:3.11-slim
WORKDIR /app
COPY kafka/requirements.txt /tmp/kafka-requirements.txt
RUN pip install --no-cache-dir -r /tmp/kafka-requirements.txt
COPY . .
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["python","-m","kafka.producers.simulator_producer"]
