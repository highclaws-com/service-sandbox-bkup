FROM ghcr.io/highclaws-com/juicefs-fork:latest

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-boto3 rsync python3-pip && \
    pip3 install --no-cache-dir fastapi uvicorn[standard] --break-system-packages || pip3 install --no-cache-dir fastapi uvicorn[standard] && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY . ./
RUN chmod +x rsyncd_healthcheck.sh
