FROM python:3.12-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl make
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY scripts/jars.sh scripts/
RUN bash scripts/jars.sh
COPY . .
