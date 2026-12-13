FROM python:3.11-slim
WORKDIR /app
COPY ops/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY ops/beacon.py ./beacon.py
CMD ["python", "-u", "beacon.py"]
