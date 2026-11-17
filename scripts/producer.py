import argparse
import json
import random
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def utc_string(value):
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")


def transaction_events(rng, merchants, run_id):
    """Produit les changements d'état et la vérité terrain séparée."""
    sequence = 0
    cities = sorted({m["city"] for m in merchants})

    # Scénarios déterministes, isolés des comptes ordinaires.
    scenarios = []

    for i in range(15):
        m = merchants[i % len(merchants)]
        scenarios.append((
            f"W-SHARED-{i:03d}", m["merchant_id"], "D-SHARED",
            75.0, m["city"], "P2M", "shared_device"
        ))

    cycle = ["W-CYCLE-A", "W-CYCLE-B", "W-CYCLE-C"]
    for i in range(3):
        scenarios.append((
            cycle[i], cycle[(i + 1) % 3], f"D-CYCLE-{i}",
            300.0, cities[0], "P2P", "transfer_cycle"
        ))

    for i in range(30):
        scenarios.append((
            f"W-SENDER-{i:03d}", "W-COLLECTOR", f"D-SENDER-{i:03d}",
            round(rng.uniform(5, 40), 2), cities[0], "P2P", "collector"
        ))

    while True:
        if sequence < len(scenarios):
            payer, payee, device, amount, city, kind, label = scenarios[sequence]
        else:
            number = rng.randint(1, 1000)
            payer = f"W-{number:05d}"
            device = f"D-{number:05d}"
            amount = round(rng.uniform(5, 5000), 2)
            label = None

            if rng.random() < 0.7:
                merchant = rng.choice(merchants)
                payee = merchant["merchant_id"]
                city = merchant["city"]
                kind = "P2M"
            else:
                beneficiary = rng.randint(1, 1000)
                while beneficiary == number:
                    beneficiary = rng.randint(1, 1000)
                payee = f"W-{beneficiary:05d}"
                city = rng.choice(cities)
                kind = "P2P"

        sequence += 1
        tx_id = f"TX-{run_id}-{sequence:08d}"

        if label:
            statuses = ["INITIATED", "AUTHORIZED", "COMPLETED"]
        elif rng.random() < 0.12:
            statuses = ["INITIATED", "REJECTED"]
        else:
            statuses = ["INITIATED", "AUTHORIZED", "COMPLETED"]
            if rng.random() < 0.03:
                statuses.append("REVERSED")

        channel = "QR" if kind == "P2M" else rng.choice(["APP", "USSD"])

        for status in statuses:
            event = {
                "tx_id": tx_id,
                "type": kind,
                "payer_wallet": payer,
                "payee_id": payee,
                "device_id": device,
                "city": city,
                "channel": channel,
                "status": status,
                "amount_mad": amount,
            }
            yield event, label


def timestamp_event(event, reference, late):
    event = dict(event)
    event["event_time"] = utc_string(
        reference - timedelta(seconds=late)
    )
    return event


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--rate", type=float, default=20)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bootstrap-servers", default="kafka:19092")
    args = parser.parse_args()

    if args.n < 500 or args.rate <= 0:
        parser.error("--n doit être >= 500 et --rate doit être > 0")

    rng = random.Random(args.seed)
    with open(ROOT / "data" / "merchants.json", encoding="utf-8-sig") as f:
        merchants = json.load(f)

    assert len(merchants) == 300, "Le référentiel doit contenir 300 commerçants"

    run_id = (
        f"FILE-{args.seed}"
        if args.mode == "file"
        else uuid.uuid4().hex[:12]
    )
    stream = transaction_events(rng, merchants, run_id)

    # Les annotations de test restent hors des événements métier.
    labels = {}

    def record_label(event, label):
        if label:
            labels[event["tx_id"]] = label

    def save_labels():
        path = ROOT / "data" / f"injected_scenarios_{run_id}.json"
        path.write_text(
            json.dumps(labels, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
        return path

    if args.mode == "file":
        duplicate_count = round(args.n * 0.02)
        base_count = args.n - duplicate_count
        reference = datetime.now(timezone.utc).replace(microsecond=0)
        rows = []

        for i in range(base_count):
            event, label = next(stream)

            # Publication simulée sur les dernières 24 heures.
            arrival = reference - timedelta(
                seconds=86400 * (base_count - 1 - i) / base_count
            )
            delay = rng.randint(1, 900) if rng.random() < 0.05 else 0
            event = timestamp_event(event, arrival, delay)
            rows.append((arrival, event))
            record_label(event, label)

        # Copies exactes : même tx_id, même status et même event_time.
        for arrival, event in rng.sample(rows, duplicate_count):
            rows.append((
                arrival + timedelta(seconds=rng.randint(1, 30)),
                dict(event)
            ))

        rows.sort(key=lambda row: row[0])
        output = ROOT / "data" / "transactions_history.jsonl"
        with open(output, "w", encoding="utf-8") as f:
            for _, event in rows:
                f.write(json.dumps(event, ensure_ascii=False) + "\n")

        unique = {(e["tx_id"], e["status"]) for _, e in rows}
        print("Fichier :", output)
        print("Événements :", len(rows))
        print("Doublons :", len(rows) - len(unique))
        print("Transactions injectées :", len(labels))
        print("Vérité terrain :", save_labels())
        return

    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
    )

    recent = deque(maxlen=2000)
    pending = deque()
    sent = 0
    start = time.monotonic()

    try:
        while True:
            duplicate = bool(recent) and rng.random() < 0.02
            label = None
            delay = 0

            if duplicate:
                event = dict(rng.choice(recent))
            else:
                base, label = next(stream)
                # Premier retard contrôlé de 15 min pour faciliter le test.
                delay = (
                    900 if sent == 100
                    else rng.randint(1, 900) if rng.random() < 0.05
                    else 0
                )
                event = timestamp_event(
                    base, datetime.now(timezone.utc), delay
                )
                recent.append(event)
                record_label(event, label)

            pending.append(producer.send(
                "transactions", key=event["tx_id"], value=event
            ))

            # Vérifie les accusés de réception sans vider chaque message.
            if len(pending) >= max(1, int(args.rate)):
                while pending:
                    pending.popleft().get(timeout=30)

            sent += 1

            if delay or duplicate or label:
                print(json.dumps({
                    "published_at": utc_string(datetime.now(timezone.utc)),
                    "tx_id": event["tx_id"],
                    "status": event["status"],
                    "event_time": event["event_time"],
                    "simulated_delay_seconds": delay,
                    "duplicate": duplicate,
                    "scenario": label,
                }), flush=True)

            if sent % 100 == 0:
                elapsed = time.monotonic() - start
                print(
                    f"Envoyés={sent}, débit moyen={sent / elapsed:.2f} evt/s",
                    flush=True
                )
                save_labels()

            remaining = start + sent / args.rate - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)

    except KeyboardInterrupt:
        print("\nArrêt du producteur.")
    finally:
        while pending:
            pending.popleft().get(timeout=30)
        producer.flush(timeout=30)
        producer.close(timeout=30)
        print("Vérité terrain :", save_labels())


if __name__ == "__main__":
    main()