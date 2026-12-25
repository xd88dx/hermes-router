# hermes-router: the router end. Farm connectors run on each Hermes
# host next to its gateway and are not part of this image, except that
# the router serves connector/connector.py to farms as an auto-update.
FROM python:3.12-alpine

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# The router expects router.py, connector-latest.py, config.json,
# .env, and data/ side by side; config and .env are mounted at runtime.
COPY router/router.py ./router.py
COPY connector/connector.py ./connector-latest.py

RUN adduser -D -H router \
    && mkdir -p /app/data \
    && chown -R router:router /app
USER router

EXPOSE 26511
VOLUME ["/app/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python3 -c "import socket; socket.create_connection(('127.0.0.1', 26511), 3).close()"

CMD ["python3", "router.py"]
