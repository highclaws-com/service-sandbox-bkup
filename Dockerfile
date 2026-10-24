FROM ghcr.io/highclaws-com/juicefs-fork:latest

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3 python3-pip rsync && \
    pip3 install --no-cache-dir --break-system-packages uv==0.13.5 && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-cache \
    --python /usr/bin/python3
ENV PATH="/app/.venv/bin:${PATH}"

COPY . ./
RUN chmod +x rsyncd_healthcheck.sh
