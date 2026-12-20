import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

DEPARTMENTS = [
    "Traumatologie",
    "Cardiologie",
    "Pédiatrie",
    "Urgences générales",
    "Neurologie",
]

CITY_DESK_CODES = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TAN",
}


def load_facilities(path: str) -> tuple[list[dict], dict[str, dict], dict[str, list[dict]], dict[str, list[dict]]]:
    """Load facilities and precompute valid intra-group and inter-group CHU transfer targets."""
    with open(path, "r", encoding="utf-8") as f:
        facilities = json.load(f)

    by_id = {fac["facility_id"]: fac for fac in facilities}
    same_group_others: dict[str, list[dict]] = {}
    inter_group_chus: dict[str, list[dict]] = {}

    for fac in facilities:
        fid = fac["facility_id"]
        grp = fac["hospital_group"]
        same_group_others[fid] = [
            other for other in facilities
            if other["facility_id"] != fid and other["hospital_group"] == grp
        ]
        inter_group_chus[fid] = [
            other for other in facilities
            if other["hospital_group"] != grp and other["type"] == "CHU"
        ]

    return facilities, by_id, same_group_others, inter_group_chus


def choose_transfer_destination(
    src_fac: dict,
    rng: random.Random,
    same_group_others: dict[str, list[dict]],
    inter_group_chus: dict[str, list[dict]],
) -> dict:
    """Pick a valid transfer destination: never self; inter-group only to a CHU."""
    fid = src_fac["facility_id"]
    intra = same_group_others[fid]
    inter_chus = inter_group_chus[fid]

    if inter_chus and (not intra or rng.random() < 0.20):
        return rng.choice(inter_chus)

    weights = [3 if f["type"] in ("CHU", "HOPITAL_REGIONAL") else 1 for f in intra]
    return rng.choices(intra, weights=weights, k=1)[0]


def sample_wait_minutes(priority: int, rng: random.Random) -> int:
    """Sample realistic waiting time (minutes) correlated with triage priority."""
    ranges = {
        1: (2, 16),
        2: (5, 28),
        3: (12, 48),
        4: (20, 70),
        5: (30, 95),
    }
    low, high = ranges[priority]
    return rng.randint(low, high)


def format_utc(dt: datetime) -> str:
    """Format a UTC datetime as YYYY-MM-DDTHH:MM:SSZ."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_desk_id(city: str, rng: random.Random) -> str:
    """Generate a triage desk identifier such as T-CAS-03."""
    code = CITY_DESK_CODES.get(city, city[:3].upper())
    return f"T-{code}-{rng.randint(1, 5):02d}"


def build_event(
    visit_id: str,
    patient_id: str,
    facility: dict,
    status: str,
    priority: int | None,
    wait_minutes: int | None,
    department: str,
    desk_id: str | None,
    transfer_to: str | None,
    event_dt: datetime,
) -> dict:
    """Construct a single emergency visit event matching the UrgenceNet JSON schema."""
    return {
        "visit_id": visit_id,
        "patient_id": patient_id,
        "facility_id": facility["facility_id"],
        "city": facility["city"],
        "status": status,
        "priority": priority,
        "wait_minutes": wait_minutes,
        "department": department,
        "desk_id": desk_id,
        "transfer_to": transfer_to,
        "event_time": format_utc(event_dt),
    }


def build_visit_lifecycle(
    visit_id: str,
    patient_id: str,
    facility: dict,
    arrived_dt: datetime,
    rng: random.Random,
    transfer_to_id: str | None = None,
) -> list[tuple[datetime, dict]]:
    """Build the 4 lifecycle events (emit_dt, event_dict) for one emergency visit."""
    priority = rng.choices([1, 2, 3, 4, 5], weights=[10, 22, 36, 22, 10], k=1)[0]
    wait_minutes = sample_wait_minutes(priority, rng)
    triage_offset = rng.randint(1, max(1, min(8, wait_minutes - 1))) if wait_minutes > 1 else 1
    care_duration = rng.randint(15, 180)
    department = rng.choice(DEPARTMENTS)
    desk_id = make_desk_id(facility["city"], rng)
    final_status = "TRANSFERRED" if transfer_to_id else "DISCHARGED"

    timestamps = [
        ("ARRIVED", arrived_dt, None, None, None, None),
        ("TRIAGED", arrived_dt + timedelta(minutes=triage_offset), priority, None, desk_id, None),
        ("CARE_STARTED", arrived_dt + timedelta(minutes=wait_minutes), priority, wait_minutes, None, None),
        (final_status, arrived_dt + timedelta(minutes=wait_minutes + care_duration), priority, None, None, transfer_to_id),
    ]

    events: list[tuple[datetime, dict]] = []
    for status, emit_dt, prio, wait_m, desk, t_to in timestamps:
        actual_event_dt = emit_dt
        if rng.random() < 0.05:
            delay = timedelta(minutes=rng.randint(1, 15), seconds=rng.randint(0, 59))
            actual_event_dt = emit_dt - delay

        evt = build_event(
            visit_id=visit_id,
            patient_id=patient_id,
            facility=facility,
            status=status,
            priority=prio,
            wait_minutes=wait_m,
            department=department,
            desk_id=desk,
            transfer_to=t_to,
            event_dt=actual_event_dt,
        )
        events.append((emit_dt, evt))

    return events


def generate_file(
    output_path: str,
    facilities_path: str,
    target_events: int,
    seed: int,
) -> None:
    """Generate deterministic historical events in JSONL format for batch/graph parts."""
    rng = random.Random(seed)
    facilities, by_id, same_group_others, inter_group_chus = load_facilities(facilities_path)
    facility_weights = [
        6 if f["type"] == "CHU" else (4 if f["type"] == "HOPITAL_REGIONAL" else (2 if f["type"] == "CLINIQUE" else 1))
        for f in facilities
    ]

    base_visits = max(1, round(target_events / (4 * 1.02)))
    start_dt = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    span_seconds = 30 * 24 * 3600

    all_emitted: list[tuple[datetime, dict]] = []
    visit_seq = 1
    patient_seq = 1

    def next_visit_id() -> str:
        nonlocal visit_seq
        vid = f"V-{visit_seq:07d}"
        visit_seq += 1
        return vid

    def next_patient_id() -> str:
        nonlocal patient_seq
        pid = f"P-{patient_seq:05d}"
        patient_seq += 1
        return pid

    # 1. Patients with >= 4 transfers (chains of 4-5 consecutive transfers)
    for _ in range(min(22, max(1, base_visits // 500))):
        if visit_seq > base_visits:
            break
        pid = next_patient_id()
        current_fac = rng.choices(facilities, weights=facility_weights, k=1)[0]
        cur_dt = start_dt + timedelta(seconds=rng.randint(0, span_seconds - 5 * 24 * 3600))
        chain_len = rng.randint(4, 5)
        for _step in range(chain_len):
            if visit_seq > base_visits:
                break
            dst_fac = choose_transfer_destination(current_fac, rng, same_group_others, inter_group_chus)
            vid = next_visit_id()
            lifecycle = build_visit_lifecycle(vid, pid, current_fac, cur_dt, rng, transfer_to_id=dst_fac["facility_id"])
            all_emitted.extend(lifecycle)
            cur_dt = lifecycle[-1][0] + timedelta(minutes=rng.randint(20, 120))
            current_fac = dst_fac

    # 2. Transfer loops A -> B -> A within a hospital group
    for _ in range(min(28, max(1, base_visits // 400))):
        if visit_seq + 1 > base_visits:
            break
        pid = next_patient_id()
        fac_a = rng.choices(facilities, weights=facility_weights, k=1)[0]
        fac_b = rng.choice(same_group_others[fac_a["facility_id"]])
        cur_dt = start_dt + timedelta(seconds=rng.randint(0, span_seconds - 3 * 24 * 3600))

        v1 = next_visit_id()
        l1 = build_visit_lifecycle(v1, pid, fac_a, cur_dt, rng, transfer_to_id=fac_b["facility_id"])
        all_emitted.extend(l1)

        cur_dt2 = l1[-1][0] + timedelta(minutes=rng.randint(30, 180))
        v2 = next_visit_id()
        l2 = build_visit_lifecycle(v2, pid, fac_b, cur_dt2, rng, transfer_to_id=fac_a["facility_id"])
        all_emitted.extend(l2)

    # 3. Patients admitted across multiple facilities (without necessarily transferring)
    multi_fac_patients: list[str] = [next_patient_id() for _ in range(min(700, max(1, base_visits // 15)))]
    for pid in multi_fac_patients:
        if visit_seq + 1 > base_visits:
            break
        chosen = rng.sample(facilities, k=rng.randint(2, 3))
        cur_dt = start_dt + timedelta(seconds=rng.randint(0, span_seconds - 10 * 24 * 3600))
        for fac in chosen:
            if visit_seq > base_visits:
                break
            vid = next_visit_id()
            t_to = (
                choose_transfer_destination(fac, rng, same_group_others, inter_group_chus)["facility_id"]
                if rng.random() < 0.16 else None
            )
            lifecycle = build_visit_lifecycle(vid, pid, fac, cur_dt, rng, transfer_to_id=t_to)
            all_emitted.extend(lifecycle)
            cur_dt = lifecycle[-1][0] + timedelta(hours=rng.randint(12, 96))

    # 4. Remaining standard emergency visits
    while visit_seq <= base_visits:
        pid = next_patient_id() if rng.random() < 0.85 else f"P-{rng.randint(1, max(1, patient_seq - 1)):05d}"
        fac = rng.choices(facilities, weights=facility_weights, k=1)[0]
        arrived_dt = start_dt + timedelta(seconds=rng.randint(0, span_seconds))
        t_to = (
            choose_transfer_destination(fac, rng, same_group_others, inter_group_chus)["facility_id"]
            if rng.random() < 0.16 else None
        )
        vid = next_visit_id()
        all_emitted.extend(build_visit_lifecycle(vid, pid, fac, arrived_dt, rng, transfer_to_id=t_to))

    # Inject ~2% duplicate events (exact same visit_id and status)
    dup_count = max(0, target_events - len(all_emitted))
    if dup_count == 0:
        dup_count = max(1, round(len(all_emitted) * 0.02))
    dup_samples = rng.choices(all_emitted, k=dup_count)
    for emit_dt, evt in dup_samples:
        dup_dt = emit_dt + timedelta(seconds=rng.randint(2, 90))
        all_emitted.append((dup_dt, dict(evt)))

    all_emitted.sort(key=lambda pair: pair[0])

    out_file = Path(output_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    with open(out_file, "w", encoding="utf-8") as f:
        for _emit_dt, evt in all_emitted:
            f.write(json.dumps(evt, ensure_ascii=False) + "\n")


def run_kafka_mode(
    facilities_path: str,
    bootstrap: str,
    topic: str,
    rate: float,
    seed: int,
) -> None:
    """Continuously publish real-time emergency events to Kafka at the configured rate."""
    from kafka import KafkaProducer

    rng = random.Random(seed)
    facilities, _by_id, same_group_others, inter_group_chus = load_facilities(facilities_path)
    facility_weights = [
        6 if f["type"] == "CHU" else (4 if f["type"] == "HOPITAL_REGIONAL" else (2 if f["type"] == "CLINIQUE" else 1))
        for f in facilities
    ]

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    active_queues: list[list[dict]] = []
    recent_events: list[dict] = []
    visit_seq = 1
    patient_pool_size = 5000
    interval = 1.0 / max(0.1, rate)
    sent = 0

    print(f"Publication en cours vers {bootstrap} (topic='{topic}', rate={rate} evt/s). Ctrl+C pour arrêter.")
    try:
        while True:
            t_start = time.monotonic()

            if recent_events and rng.random() < 0.02:
                evt = dict(rng.choice(recent_events))
            else:
                if len(active_queues) < 40 or rng.random() < 0.30:
                    vid = f"V-{visit_seq:07d}"
                    visit_seq += 1
                    pid = f"P-{rng.randint(1, patient_pool_size):05d}"
                    fac = rng.choices(facilities, weights=facility_weights, k=1)[0]
                    priority = rng.choices([1, 2, 3, 4, 5], weights=[10, 22, 36, 22, 10], k=1)[0]
                    wait_minutes = sample_wait_minutes(priority, rng)
                    department = rng.choice(DEPARTMENTS)
                    desk_id = make_desk_id(fac["city"], rng)
                    t_to = (
                        choose_transfer_destination(fac, rng, same_group_others, inter_group_chus)["facility_id"]
                        if rng.random() < 0.16 else None
                    )
                    final_status = "TRANSFERRED" if t_to else "DISCHARGED"
                    active_queues.append([
                        {"visit_id": vid, "patient_id": pid, "facility": fac, "status": "ARRIVED", "priority": None, "wait_minutes": None, "department": department, "desk_id": None, "transfer_to": None},
                        {"visit_id": vid, "patient_id": pid, "facility": fac, "status": "TRIAGED", "priority": priority, "wait_minutes": None, "department": department, "desk_id": desk_id, "transfer_to": None},
                        {"visit_id": vid, "patient_id": pid, "facility": fac, "status": "CARE_STARTED", "priority": priority, "wait_minutes": wait_minutes, "department": department, "desk_id": None, "transfer_to": None},
                        {"visit_id": vid, "patient_id": pid, "facility": fac, "status": final_status, "priority": priority, "wait_minutes": None, "department": department, "desk_id": None, "transfer_to": t_to},
                    ])

                idx = rng.randrange(len(active_queues))
                spec = active_queues[idx].pop(0)
                if not active_queues[idx]:
                    active_queues.pop(idx)

                now_dt = datetime.now(timezone.utc)
                if rng.random() < 0.05:
                    now_dt = now_dt - timedelta(minutes=rng.randint(1, 15), seconds=rng.randint(0, 59))

                evt = build_event(
                    visit_id=spec["visit_id"],
                    patient_id=spec["patient_id"],
                    facility=spec["facility"],
                    status=spec["status"],
                    priority=spec["priority"],
                    wait_minutes=spec["wait_minutes"],
                    department=spec["department"],
                    desk_id=spec["desk_id"],
                    transfer_to=spec["transfer_to"],
                    event_dt=now_dt,
                )
                recent_events.append(evt)
                if len(recent_events) > 500:
                    recent_events.pop(0)

            producer.send(topic, key=evt["visit_id"], value=evt)
            sent += 1
            if sent % 200 == 0:
                producer.flush()
                print(f"{sent} événements envoyés...")

            elapsed = time.monotonic() - t_start
            if elapsed < interval:
                time.sleep(interval - elapsed)
    except KeyboardInterrupt:
        print(f"\nArrêt demandé. Total envoyé : {sent} événements.")
    finally:
        producer.flush()
        producer.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Générateur synthétique UrgenceNet.ma (fichier JSONL ou flux Kafka)")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True, help="Mode d'exécution : file ou kafka")
    parser.add_argument("--n", type=int, default=50000, help="Nombre cible d'événements en mode file (défaut : 50000)")
    parser.add_argument("--rate", type=float, default=20.0, help="Débit en événements/seconde en mode kafka (défaut : 20)")
    parser.add_argument("--bootstrap", type=str, default="kafka:9092", help="Serveurs Kafka bootstrap (défaut : kafka:9092)")
    parser.add_argument("--topic", type=str, default="urgences", help="Topic Kafka cible (défaut : urgences)")
    parser.add_argument("--output", type=str, default="data/urgences_history.jsonl", help="Fichier JSONL de sortie")
    parser.add_argument("--facilities", type=str, default="data/facilities.json", help="Référentiel établissements JSON")
    parser.add_argument("--seed", type=int, default=42, help="Graine aléatoire fixe pour la reproductibilité")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.mode == "file":
        generate_file(
            output_path=args.output,
            facilities_path=args.facilities,
            target_events=args.n,
            seed=args.seed,
        )
    else:
        run_kafka_mode(
            facilities_path=args.facilities,
            bootstrap=args.bootstrap,
            topic=args.topic,
            rate=args.rate,
            seed=args.seed,
        )


if __name__ == "__main__":
    main()
