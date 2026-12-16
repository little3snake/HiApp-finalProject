FROM postgres:17
RUN apt-get update && apt-get install -y --no-install-recommends python3-venv \
    && rm -rf /var/lib/apt/lists/* \
    && python3 -m venv /opt/patroni \
    && /opt/patroni/bin/pip install --no-cache-dir "patroni[etcd3,psycopg3]==4.0.7"
ENV PATH="/opt/patroni/bin:${PATH}"
COPY ha/patroni.yaml /etc/patroni.yaml
USER postgres
ENTRYPOINT ["patroni", "/etc/patroni.yaml"]
