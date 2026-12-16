FROM postgres:18-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/patroni \
    && /opt/patroni/bin/pip install --no-cache-dir 'patroni[psycopg3,etcd3]==4.1.6'
ENV PATH="/opt/patroni/bin:/usr/lib/postgresql/18/bin:${PATH}"
COPY config.yaml /etc/patroni.yaml
COPY entrypoint.sh /usr/local/bin/start-patroni
RUN sed -i 's/\r$//' /usr/local/bin/start-patroni && chmod 755 /usr/local/bin/start-patroni
ENTRYPOINT ["/usr/local/bin/start-patroni"]
