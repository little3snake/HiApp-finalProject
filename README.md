# Open-bid auction

[Architecture](defense-materials/architecture.png) · [Database ERD](erd.png)

## Run on Windows

Start Docker Desktop and open PowerShell in the project folder. Run the first command and wait for both HTTP services to be ready. Use Python 3 for the checks.

```powershell
powershell -ExecutionPolicy Bypass -File .\start.ps1
python demo.py smoke     # bids and winner
python demo.py load      # 300 requests per run, 24 workers
python demo.py recovery  # Kafka outage
python demo.py ha        # database failover
```

- **pgAdmin:** `127.0.0.1:15432`, database and user `postgres`, password `password`. Startup applies `schema.sql`.
- **KafkIO:** `localhost:19092`, `PLAINTEXT`, topic `auction.closed.v1`.
- **Stop:** `docker compose down`.

## Course topics

| Topic | In this project |
| --- | --- |
| Foundations | PostgreSQL handles bids. Kafka delivers notifications. Load test covers one lot and 24 lots. |
| Data models and queries | PostgreSQL tables and queries in [sql/](sql/). |
| Storage and retrieval | Indexes for bid history, due lots and pending events. |
| Encoding | Versioned JSON, UUIDs, timestamps and integer cents. |
| Replication | PostgreSQL streams WAL to two standbys. `ANY 1` waits for one. |
| Partitioning | Four PostgreSQL bid partitions and three Kafka topic partitions, keyed by lot ID. |
| Transactions | [place_bid](sql/place_bid.sql) saves the bid and price. [close_auction](sql/close_auction.sql) saves the result and Outbox event. |
| Distributed systems | Patroni promotes a standby. HAProxy routes new SQL connections. |
| Consistency and consensus | Read Committed with lot row locks. etcd uses Raft with a 2-of-3 majority. |
| Event-driven architecture | A publisher sends Outbox events to Kafka. The consumer deduplicates by `event_id`. |
