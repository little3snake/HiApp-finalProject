# Open-bid online auction

Solo final project for Data-Intensive Application Development. Bids are public, prices use integer cents, and the highest accepted bid wins at the deadline.

The stack uses PostgreSQL 17, Patroni for failover, three etcd voters for leader coordination, HAProxy for SQL routing, and Apache Kafka for notifications.

See the [C4 architecture diagram](defense-materials/architecture.png) for the service, database and event flows.

## 1. Start the project on Windows

1. Open **Docker Desktop** from Start. Wait until the engine shows **Running** and uses Linux containers.
2. In File Explorer, open the **auction** folder. Right-click a blank area and choose **Open in Terminal**. Use a PowerShell tab.
3. Run:

   ```powershell
   powershell -ExecutionPolicy Bypass -File .\start.ps1
   docker compose ps
   ```

4. On the first run, wait for the images and build dependencies. The script waits for a PostgreSQL primary and an eligible quorum standby, then creates two logical databases and the three-partition Kafka topic. Wait for **HTTP 8091 ready** and **HTTP 8092 ready**.
5. Check Python 3 with `python --version`. Use `py -3` in the commands below if that is your Python launcher. Docker builds the Java application, so a host JDK and Maven are optional.

### Open the databases in pgAdmin

1. Run `start.ps1` as shown above. It runs [sql/schema.sql](sql/schema.sql) through `psql` and creates both databases.
2. In pgAdmin, right-click **Databases → Refresh**. Right-click **auction** or **notifications** and choose **Query Tool**. Open a separate tab for each database.
3. Run SQL queries such as `SELECT * FROM public.lots;` in **auction** or `SELECT * FROM public.winner_notifications;` in **notifications**. Skip `schema.sql` in Query Tool. Its `\gexec`, `\connect` and `\ir` commands are handled by `psql`.

## 2. Run the business demo

```powershell
python demo.py smoke
```

Look for **PASS**. The script creates a lot, repeats Alice’s accepted request, sends two equal bids concurrently, waits for closing, tries a late bid, and reads the winner’s notification. It also closes an empty lot. The output includes the lot ID, bid history and winner.

### Show the auction functions in pgAdmin

1. Open **auction → Schemas → public → Functions**. Refresh if needed, then right-click **place_bid → Scripts → CREATE Script**. Repeat for **close_auction** to see how closure and its event are saved together. The sources are [sql/place_bid.sql](sql/place_bid.sql) and [sql/close_auction.sql](sql/close_auction.sql).
2. Open **Query Tool** on database **auction** and run the commands up to the last `SELECT`. Click **Data Output** to see the public price. Then select and run `ROLLBACK;` separately on the same tab to remove the test lot and its bid.

   ```sql
   BEGIN;
   INSERT INTO lots (id, title, start_cents, step_cents, closes_at)
   VALUES ('ea000000-0000-0000-0000-000000000001', 'Function demo',
           10000, 100, clock_timestamp() + interval '5 minutes');
   SELECT * FROM public.place_bid(
       'ea000000-0000-0000-0000-000000000001',
       'ea000000-0000-0000-0000-000000000002', 'alice', 10000
   );
   SELECT leader, price_cents FROM lots WHERE id = 'ea000000-0000-0000-0000-000000000001';
   ROLLBACK;
   ```

The explicit transaction here keeps the live demo data disposable. The Java bid endpoint calls the function as one SQL statement. PostgreSQL runs the whole call atomically.

### Optional manual path in Postman

1. Select **New → HTTP**. Choose **POST** and enter `http://127.0.0.1:8091/api/lots`.
2. Select **Body → raw → JSON**. Paste the body below and click **Send**. Copy `id` from the response.

   ```json
   {"title":"Signed first edition","startCents":10000,"stepCents":100,"seconds":90}
   ```

3. Create a second **POST** request to `http://127.0.0.1:8091/api/lots/<id>/bids`. In **Headers**, add `Idempotency-Key` with a UUID. Generate one with `[guid]::NewGuid()` in PowerShell.
4. In **Body → raw → JSON**, use `{"bidder":"alice","amountCents":10000}`. Click **Send** twice with the same key and body. Both responses identify the same accepted bid.
5. Replace the header value with a new UUID. Change the bidder to `bob` and amount to `10100`. Click **Send** before the deadline.
6. After the deadline, send **GET** to `http://127.0.0.1:8091/api/lots/<id>`. Look for `closedAt`, `leader` and `priceCents`. Use `/api/lots/<id>/bids` for history and `http://127.0.0.1:8092/api/notifications/<id>` for the winner notice.

## 3. Show load and SQL

Open [the database ERD](erd.png) for both logical databases. In pgAdmin, select a database and open **ERD for Database** to inspect its live schema.

```powershell
python demo.py load --requests 300 --workers 24
```

Read **hot** and **spread** in the console. Both use 300 requests and the same client concurrency. Compare response rate, p95 and retry counts. HTTP 409 is a business rejection. Compare the accepted and rejected counts as well, since the scenarios can do different amounts of write work. The client records results in `evidence/load.json`.

Paste a lot ID from the smoke test into this PowerShell block:

```powershell
$lot = 'PASTE-LOT-ID-HERE'
docker compose run --rm -T sql -d auction -c "SELECT bidder, amount_cents, accepted_at FROM bids WHERE lot_id = '$lot' ORDER BY amount_cents DESC"
docker compose run --rm -T sql -d auction -f /auction-sql/distribution.sql
```

The second command seeds historical bids, shows row counts for all four partitions and runs `EXPLAIN (ANALYZE, BUFFERS)` for one lot. Look for one selected partition and its local history index.

**SQL GUI:** In pgAdmin, right-click **Servers → Register → Server**. Set a name on **General**. On **Connection**, use host `127.0.0.1`, port `15432`, maintenance database `postgres`, user `postgres`, and password `password`. Click **Save**. Expand **Databases → auction → Schemas → public → Tables** or right-click `auction` and open **Query Tool**. Through HAProxy this connection always targets the current primary.

## 4. Show Kafka recovery and duplicate delivery

```powershell
python demo.py recovery
```

The script stops Kafka, checks that the closed lot already has an unpublished Outbox row, restarts Kafka, and prints the resulting event. It sends the same event ID again, waits for the consumer to catch up, and checks the notification count. Run it with all three database nodes up.

To see the topic configuration and which partitions have received data:

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic auction.closed.v1
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic auction.closed.v1
```

Run the load test at least two minutes before the offsets check. Its lots close automatically 120 seconds after creation. Nonzero end offsets in several partitions show how their events were distributed. Inspect the JSON record printed by the recovery test. A lot UUID is the Kafka key. The event UUID is the deduplication ID.

**Kafka GUI:** In KafkIO, add a local cluster with bootstrap server `localhost:19092` and security protocol `PLAINTEXT`. Open the topic `auction.closed.v1` to inspect JSON, keys, partitions and offsets. Open consumer group `winner-notifications` to check its progress.

## 5. Show replication, failover and consensus

With the full stand running:

```powershell
docker compose exec -T db1 patronictl -c /etc/patroni.yaml list
docker compose run --rm -T sql -d auction -c "SHOW synchronous_standby_names"
docker compose run --rm -T sql -d auction -c "SELECT application_name, state, sync_state FROM pg_stat_replication"
docker compose exec -T etcd1 etcdctl endpoint status --cluster -w table
python -u demo.py ha
```

1. Find the PostgreSQL leader, the `ANY 1 (...)` setting, and both eligible standbys marked `quorum`. In the etcd output, identify its separate Raft leader and term.
2. The test stops each standby in turn and accepts a bid with only the other standby available. It then commits a bid, stops the primary, waits for promotion, verifies that the original bid is present, and writes a new bid through the same API.
3. The test restores the stopped PostgreSQL node and removes one etcd voter. A bid can still succeed. It then removes another voter and waits for the database writer lease to expire. The API returns 503 when it can no longer confirm a bid.
4. The test restarts the voters and confirms bidding resumes. To stop the stand and preserve its data, run `docker compose down`.

## Designs to explain

| Topic | Implementation |
|---|---|
| Architecture and foundations | A transactional command path and asynchronous notifications. The load script varies contention while keeping request count and concurrency fixed. |
| Data modeling and storage | The auction service owns lots, bids and Outbox. Notifications owns a separate logical database. A covering history index accelerates reads and adds write work. |
| Encoding and events | JSON with a version, event UUID, lot UUID, timestamp, and integer cents. Kafka uses the lot UUID as the partition key. |
| Replication and partitioning | One PostgreSQL primary streams WAL to two standbys. With Patroni quorum mode and strict synchronization, a commit waits for any one eligible standby to flush the commit record. PostgreSQL hash-partitions bid history by lot ID. Kafka partitions its log separately on one broker. |
| Consistency and consensus | Patroni stores the primary lease in etcd, where Raft requires two of three voters. HAProxy sends SQL connections to the Patroni primary. The PostgreSQL WAL and the etcd log contain different data. |
| Transactions and consistency | The API and closing job each call one PostgreSQL function under Read Committed. `place_bid` saves the bid and public price. `close_auction` saves the closure and Outbox event. Both functions lock the same lot row and check the database clock after acquiring the lock. |
| Failure handling | Closing and inserting the Outbox row commit together. The publisher marks the row after the broker acknowledges it. A crash in that interval can resend the original event. The consumer inserts with a unique event ID before its record offset is acknowledged. |

The lab uses a trusted local bidder identifier and fixed demo database credentials. Published endpoints are bound to loopback.

If an API request reports an unavailable database, retry the same bid with its original key after recovery. If a service fails to start, inspect `docker compose ps -a` and `docker compose logs --tail 80 <service>`. After changing code, run the start script again to rebuild.
