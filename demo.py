"""Run the auction smoke test, load comparison, or Kafka recovery demonstration."""
import argparse
import collections
import concurrent.futures
import csv
import datetime
import json
import math
import pathlib
import subprocess
import time
import urllib.error
import urllib.request
import uuid

API = "http://127.0.0.1:8091/api"
NOTIFICATIONS = "http://127.0.0.1:8092/api"


def http(path, body=None, key=None, base=API):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    if key:
        headers["Idempotency-Key"] = str(key)
    request = urllib.request.Request(base + path, data=data, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def lot(title, seconds):
    status, result = http("/lots", {"title": title, "startCents": 10000, "stepCents": 100, "seconds": seconds})
    assert status == 201, (status, result)
    return result["id"]


def bid(lot_id, bidder, amount, key=None):
    return http(f"/lots/{lot_id}/bids", {"bidder": bidder, "amountCents": amount}, key or uuid.uuid4())


def wait_for(check, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(0.25)
    raise RuntimeError("Expected state was not reached before timeout")


def closed(lot_id, seconds=30):
    def lookup():
        status, result = http(f"/lots/{lot_id}")
        return result if status == 200 and result["closedAt"] else None
    return wait_for(lookup, seconds)


def notices(lot_id):
    status, result = http(f"/notifications/{lot_id}", base=NOTIFICATIONS)
    assert status == 200, (status, result)
    return result


def smoke():
    lot_id = lot("Collectible book", 8)
    print(f"Lot {lot_id}")
    key = uuid.uuid4()
    first = bid(lot_id, "alice", 10000, key)
    assert first[0] == 200 and bid(lot_id, "alice", 10000, key) == first
    assert bid(lot_id, "alice", 10100, key)[0] == 409
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as workers:
        competing = list(workers.map(lambda name: bid(lot_id, name, 10100), ["bob", "carol"]))
    assert sorted(result[0] for result in competing) == [200, 409], competing
    winner = next(result[1]["bidder"] for result in competing if result[0] == 200)
    empty_lot = lot("No-bid lot", 2)
    result = closed(lot_id)
    assert result["leader"] == winner and result["priceCents"] == 10100, result
    assert bid(lot_id, "late", 10500)[0] == 409
    assert bid(lot_id, "alice", 10000, key) == first
    status, history = http(f"/lots/{lot_id}/bids")
    assert status == 200 and [b["amountCents"] for b in history] == [10100, 10000], history
    notification = wait_for(lambda: notices(lot_id))
    assert len(notification) == 1 and notification[0]["bidder"] == winner, notification
    assert closed(empty_lot)["leader"] is None and not notices(empty_lot)
    print(json.dumps({"result": result, "history": history, "notification": notification}, indent=2))
    print("PASS: idempotency, equal bids, deadline, empty lot and winner notification")
    deadline_race()


def deadline_race():
    lot_id = lot("Closing-time race", 4)
    assert bid(lot_id, "baseline", 10000)[0] == 200
    _, snapshot = http(f"/lots/{lot_id}")
    cutoff = datetime.datetime.fromisoformat(snapshot["closesAt"])
    time.sleep(max(0, cutoff.timestamp() - time.time() - 0.12))
    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as workers:
        responses = list(workers.map(lambda i: bid(lot_id, f"racer-{i}", 10100 + 100 * i), range(32)))
    assert all(code in (200, 409) for code, _ in responses), responses
    outcome = closed(lot_id)
    status, history = http(f"/lots/{lot_id}/bids")
    assert status == 200 and history
    assert all(datetime.datetime.fromisoformat(row["acceptedAt"]) < cutoff for row in history), history
    assert (outcome["leader"], outcome["priceCents"]) == (history[0]["bidder"], history[0]["amountCents"])
    print(f"PASS: closing-time race, {len(history)} accepted before cutoff, winner {outcome['leader']}")


def compose(*args, payload=None):
    return subprocess.run(
        ["docker", "compose", *args], input=payload, check=True, text=True,
        stdout=subprocess.PIPE, cwd=pathlib.Path(__file__).resolve().parent,
    ).stdout


def sql(statement, database="auction"):
    return compose("run", "--rm", "-T", "--no-deps", "sql", "-d", database, "--csv", "-c", statement)


def sql_rows(statement):
    return list(csv.DictReader(sql(statement).splitlines()))


def cluster(member):
    output = compose("exec", "-T", member, "patronictl", "-c", "/etc/patroni.yaml", "list", "-f", "json")
    return json.loads(output)


def quorum_standbys():
    try:
        rows = sql_rows("SELECT application_name FROM pg_stat_replication "
                        "WHERE state = 'streaming' AND sync_state = 'quorum'")
        return {row["application_name"] for row in rows}
    except subprocess.CalledProcessError:
        return set()


def ha():
    members = {"db1", "db2", "db3"}
    status = cluster("db1")
    original = next(row["Member"] for row in status if row["Role"] == "Leader")
    assert all(row["State"] in {"running", "streaming"} for row in status), status
    assert len(status) == 3, status
    standbys = members - {original}
    wait_for(lambda: quorum_standbys() == standbys, 65)

    lot_id = lot("PostgreSQL primary failover", 600)
    for index, stopped in enumerate(sorted(standbys)):
        compose("stop", stopped)
        try:
            remaining = next(iter(standbys - {stopped}))
            wait_for(lambda: quorum_standbys() == {remaining}, 35)
            assert bid(lot_id, f"quorum-{index}", 10000 + index * 100)[0] == 200
            print(f"PASS: {remaining} alone confirmed a bid while {stopped} was down")
        finally:
            compose("start", stopped)
        wait_for(lambda: quorum_standbys() == standbys, 65)

    assert bid(lot_id, "alice", 10200)[0] == 200
    print(f"Stopping primary {original} after a committed bid")
    survivor = sorted(members - {original})[0]
    compose("stop", original)
    try:
        def promoted():
            try:
                rows = cluster(survivor)
                leader = next((row["Member"] for row in rows if row["Role"] == "Leader"), None)
                return leader if leader and leader != original and quorum_standbys() else None
            except subprocess.CalledProcessError:
                return None

        new_primary = wait_for(promoted, 65)

        def after_failover():
            try:
                code, snapshot = http(f"/lots/{lot_id}")
                return snapshot if code == 200 else None
            except OSError:
                return None

        snapshot = wait_for(after_failover, 20)
        assert snapshot["leader"] == "alice" and snapshot["priceCents"] == 10200, snapshot
        assert bid(lot_id, "bob", 10300)[0] == 200
        print(f"PASS: {new_primary} kept Alice's bid and accepted Bob's bid")
    finally:
        compose("start", original)

    # etcd has a separate quorum from PostgreSQL synchronous WAL replication.
    # All PostgreSQL containers and one etcd member stay online during the second outage.
    print("Stopping one etcd member (two votes remain)")
    compose("stop", "etcd3")
    try:
        assert bid(lot_id, "carol", 10400)[0] == 200
        print("PASS: the auction accepted a bid with two etcd members")
        print("Stopping a second etcd member and waiting for the writer lease to expire")
        compose("stop", "etcd2")

        def router_without_writer():
            try:
                return http(f"/lots/{lot_id}")[0] == 503
            except OSError:
                return False

        wait_for(router_without_writer, 55)
        assert bid(lot_id, "no-quorum", 10500)[0] == 503
        print("PASS: no write confirmed after etcd lost its majority")
    finally:
        compose("start", "etcd2", "etcd3")

    wait_for(quorum_standbys, 65)
    assert bid(lot_id, "restored", 10500)[0] == 200
    print("PASS: quorum restored and bidding resumed")


def recovery():
    print("Stopping Kafka")
    compose("stop", "kafka")
    try:
        lot_id = lot("Outbox recovery", 5)
        assert bid(lot_id, "alice", 10000)[0] == 200
        assert closed(lot_id)["leader"] == "alice"
        pending = sql(f"SELECT published_at IS NULL AS pending FROM outbox WHERE lot_id = '{lot_id}'")
        assert pending.splitlines()[-1] in {"t", "true"}, pending
        assert notices(lot_id) == []
        print("PASS: lot closed and the event is pending while the broker is down")
    finally:
        compose("start", "kafka")
    before = wait_for(lambda: notices(lot_id), 60)
    payload = sql(f"SELECT payload FROM outbox WHERE lot_id = '{lot_id}'")
    event = next(csv.DictReader(payload.splitlines()))["payload"]
    print(event)
    def end_offsets():
        output = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                         "--bootstrap-server", "kafka:9092", "--topic", "auction.closed.v1")
        return {partition: int(offset) for _, partition, offset in
                (line.split(":") for line in output.splitlines() if line.startswith("auction.closed.v1:"))}

    previous_offsets = end_offsets()
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", "auction.closed.v1",
            "--property", "parse.key=true", payload=f"{lot_id}\t{event}\n")
    latest_offsets = end_offsets()
    expected = {part: offset for part, offset in latest_offsets.items() if offset > previous_offsets[part]}
    assert expected, "The replay did not reach Kafka"

    # Check the committed offsets so an unchanged row count actually tests replay.
    def caught_up():
        output = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                         "--bootstrap-server", "kafka:9092", "--describe", "--group", "winner-notifications")
        rows = [line.split() for line in output.splitlines() if line.lstrip().startswith("winner-notifications ")]
        committed = {row[2]: int(row[3]) for row in rows if row[3].isdigit()}
        return all(committed.get(part, -1) >= offset for part, offset in expected.items())
    wait_for(caught_up, 35)
    assert len(before) == 1 and notices(lot_id) == before
    print("PASS: Kafka recovered and replay left exactly one notification")


def benchmark(label, lots, requests, threads):
    ids = [lot(f"Load {label} {index + 1}", 120) for index in range(lots)]
    retries_before = http("/stats")[1]["serializationRetries"]

    def send(index):
        started = time.perf_counter()
        try:
            status = bid(ids[index % lots], f"load-{index}", 10000 + 100 * index)[0]
        except (OSError, ValueError):
            status = "transport-error"
        return status, 1000 * (time.perf_counter() - started)

    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as workers:
        samples = list(workers.map(send, range(requests)))
    elapsed = time.perf_counter() - started
    counts = collections.Counter(code for code, _ in samples)
    ordered = sorted(duration for _, duration in samples)
    result = {
        "scenario": label, "lots": lots, "requests": requests, "workers": threads,
        "rps": round(requests / elapsed, 1), "p95_ms": round(ordered[math.ceil(0.95 * requests) - 1], 1),
        "accepted": counts[200], "conflict": counts[409],
        "other_errors": requests - counts[200] - counts[409],
        "serialization_retries": http("/stats")[1]["serializationRetries"] - retries_before,
    }
    print(json.dumps(result, indent=2))
    return result


def load(requests, workers):
    assert requests > 0 and workers > 0
    warmup = lot("Warm-up", 30)
    for index in range(10):
        assert bid(warmup, "warmup", 10000 + index * 100)[0] == 200
    results = [benchmark("hot", 1, requests, workers), benchmark("spread", 24, requests, workers)]
    target = pathlib.Path(__file__).resolve().parent / "evidence"
    target.mkdir(exist_ok=True)
    (target / "load.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["smoke", "load", "recovery", "ha"])
    parser.add_argument("--requests", type=int, default=300)
    parser.add_argument("--workers", type=int, default=24)
    options = parser.parse_args()
    if options.scenario == "load":
        load(options.requests, options.workers)
    else:
        {"smoke": smoke, "recovery": recovery, "ha": ha}[options.scenario]()
