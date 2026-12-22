FROM postgres:16

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv python3-pip curl \
 && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/patroni \
 && /opt/patroni/bin/pip install --no-cache-dir "patroni[etcd3]" psycopg2-binary

ENV PATH="/opt/patroni/bin:$PATH"

RUN mkdir -p /home/postgres/pgdata \
 && chown -R postgres:postgres /home/postgres \
 && chmod 700 /home/postgres/pgdata

USER postgres
ENTRYPOINT ["patroni"]
CMD ["/config/patroni.yml"]
