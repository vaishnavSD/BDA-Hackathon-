import time
import json
import random

from .machine import Machine


# -------------------------------
# CONFIGURATION
# -------------------------------

TOTAL_MACHINES = 300
TOTAL_PLANTS = 3
INTERVAL = 1


# -------------------------------
# INITIALIZE MACHINES
# -------------------------------

machines = []

for i in range(1, TOTAL_MACHINES + 1):

    plant_id = f"P{((i - 1) % TOTAL_PLANTS) + 1:02d}"
    machine_id = f"M{i:03d}"

    # M001 is our demonstration machine
    machine = Machine(
        machine_id,
        plant_id,
        simulate_failure=(machine_id == "M001")
    )

    machines.append(machine)


# -------------------------------
# EVENT GENERATOR
# -------------------------------

def create_event(machine, event_type, code, timestamp):

    return {
        "machine_id": machine.machine_id,
        "plant_id": machine.plant_id,
        "event": event_type,
        "code": code,
        "operator_id": f"OP{random.randint(1, 50):03d}",
        "timestamp": timestamp
    }


# -------------------------------
# MAIN SIMULATOR
# -------------------------------

def run_simulator():
    print("DEBUG TEST: SIMULATOR STARTED")
    print("FactoryPulse Simulator Started!")
    print(f"Machines: {TOTAL_MACHINES}")
    print(f"Plants: {TOTAL_PLANTS}")
    print("M001: Bearing failure demonstration enabled")
    print("-" * 60)

    try:

        # Generate initial START events
        for machine in machines:

            event = create_event(
                machine,
                "START",
                None,
                machine.generate_reading()[0]["timestamp"]
            )

            print(json.dumps({
                "topic": "machine_event",
                "data": event
            }), flush=True)

        while True:

            for machine in machines:

                # Generate one sensor reading
                reading, machine_events = machine.generate_reading()
                if machine.machine_id == "M001":
                    print("M001 HEALTH:",
        reading["health"],
        "TEMPERATURE:",
        reading["temperature_c"],
        "VIBRATION:",
        reading["vibration_mm_s"],
        "STATUS:",
        reading["status"])
                     
                  
                print(json.dumps({
                    "topic": "sensor_reading",
                    "data": reading
                }), flush=True)

                # Print machine-generated events
                for event_info in machine_events:

                    event = create_event(
                        machine,
                        event_info["event"],
                        event_info["code"],
                        reading["timestamp"]
                    )

                    print(json.dumps({
                        "topic": "machine_event",
                        "data": event
                    }), flush=True)

                # Simulate production and rejection
                if machine.status == "RUNNING":

                    chance = random.random()

                    if chance < 0.05:

                        event_type = (
                            "REJECTION" if chance < 0.002
                            else "PRODUCTION"
                        )

                        event = create_event(
                            machine,
                            event_type,
                            None,
                            reading["timestamp"]
                        )

                        print(json.dumps({
                            "topic": "machine_event",
                            "data": event
                        }), flush=True)

            time.sleep(INTERVAL)

    except KeyboardInterrupt:

        print("\nFactoryPulse Simulator Stopped!")


# -------------------------------
# ENTRY POINT
# -------------------------------

if __name__ == "__main__":
    run_simulator()
