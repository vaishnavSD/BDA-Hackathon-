import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from .machine import Machine

TOTAL_MACHINES = max(1, int(os.getenv("SIMULATOR_MACHINES", "300")))
TOTAL_PLANTS = 3
EVENTS_PER_SECOND = float(os.getenv("SIMULATOR_EVENTS_PER_SECOND", "1000"))
LATE_EVENT_RATE = float(os.getenv("LATE_EVENT_RATE", "0.02"))
DUPLICATE_EVENT_RATE = float(os.getenv("DUPLICATE_EVENT_RATE", "0.01"))

if EVENTS_PER_SECOND <= 0:
    raise ValueError("SIMULATOR_EVENTS_PER_SECOND must be positive.")
if not 0 <= LATE_EVENT_RATE <= 1:
    raise ValueError("LATE_EVENT_RATE must be between 0 and 1.")
if not 0 <= DUPLICATE_EVENT_RATE <= 1:
    raise ValueError("DUPLICATE_EVENT_RATE must be between 0 and 1.")

machines = [
    Machine(
        f"M{i:03d}",
        f"P{((i - 1) % TOTAL_PLANTS) + 1:02d}",
        simulate_failure=(i == 1),
    )
    for i in range(1, TOTAL_MACHINES + 1)
]


def event_timestamp(timestamp):
    event_time = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    if random.random() < LATE_EVENT_RATE:
        event_time -= timedelta(minutes=random.randint(1, 5))
    return event_time.isoformat()


def emit(topic, data):
    envelope = {"topic": topic, "data": data}
    encoded = json.dumps(envelope)
    print(encoded, flush=True)
    if random.random() < DUPLICATE_EVENT_RATE:
        print(encoded, flush=True)


def create_event(machine, event_type, code, timestamp):
    return {
        "machine_id": machine.machine_id,
        "plant_id": machine.plant_id,
        "event": event_type,
        "code": code,
        "operator_id": f"OP{random.randint(1, 50):03d}",
        "timestamp": timestamp,
        "event_time": event_timestamp(timestamp),
        "event_id": str(uuid.uuid4()),
    }


def run_simulator():
    print(
        f"FactoryPulse simulator: {TOTAL_MACHINES} machines, "
        f"{EVENTS_PER_SECOND:g} readings/s",
        file=sys.stderr,
        flush=True,
    )
    for machine in machines:
        reading, _ = machine.generate_reading()
        emit(
            "machine_event",
            create_event(machine, "START", None, reading["timestamp"]),
        )

    interval = 1 / EVENTS_PER_SECOND
    next_event_at = time.perf_counter()
    machine_index = 0
    while True:
        delay = next_event_at - time.perf_counter()
        if delay > 0:
            time.sleep(delay)

        machine = machines[machine_index]
        machine_index = (machine_index + 1) % len(machines)
        reading, machine_events = machine.generate_reading()
        reading["event_id"] = str(uuid.uuid4())
        reading["event_time"] = event_timestamp(reading["timestamp"])
        emit("sensor_reading", reading)

        for event_info in machine_events:
            emit(
                "machine_event",
                create_event(
                    machine,
                    event_info["event"],
                    event_info["code"],
                    reading["timestamp"],
                ),
            )

        if machine.status == "RUNNING":
            chance = random.random()
            if chance < 0.05:
                event_type = "REJECTION" if chance < 0.002 else "PRODUCTION"
                emit(
                    "machine_event",
                    create_event(
                        machine,
                        event_type,
                        None,
                        reading["timestamp"],
                    ),
                )

        next_event_at += interval
        if next_event_at < time.perf_counter():
            next_event_at = time.perf_counter()


if __name__ == "__main__":
    run_simulator()





