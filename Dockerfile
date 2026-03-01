FROM python:3.11-alpine

RUN apk add --no-cache gcc musl-dev

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Persistent volume for RNS identity storage
VOLUME ["/rns-identity"]

ENV RNS_CONFIG_DIR=/rns-identity

EXPOSE 8024

ENTRYPOINT ["python", "observer.py", "--config", "/config/config.yaml"]
