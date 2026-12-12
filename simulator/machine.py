import random
from datetime import datetime, timezone


class Machine:

    def __init__(self, machine_id, plant_id, simulate_failure=False):

        self.machine_id = machine_id
        self.plant_id = plant_id
        self.simulate_failure = simulate_failure

        # Initial sensor values
        self.temperature = random.uniform(55, 65)
        self.vibration = random.uniform(1.0, 2.5)
        self.rpm = random.randint(1400, 1600)
        self.current = random.uniform(8, 12)
        self.pressure = random.uniform(4.5, 6.0)

        self.health = 100
        self.status = "RUNNING"
        self.ticks = 0
        self.failure_reported = False

    def generate_reading(self):

        self.ticks += 1
        events = []

        if self.status == "RUNNING":

            # Normal machines experience small fluctuations.
            # M001 experiences gradual deterioration.
            if self.simulate_failure:

                self.health = max(0, self.health - 0.8)

                self.temperature += random.uniform(0.3, 0.6)
                self.vibration += random.uniform(0.08, 0.15)

                self.rpm -= random.randint(0, 3)
                self.current += random.uniform(0.05, 0.15)

                # Trigger bearing failure after deterioration
                if self.ticks >= 45:

                    self.status = "FAULT"

                    if not self.failure_reported:
                        events.append({
                            "event": "FAULT",
                            "code": "BEARING_FAILURE"
                        })

                        self.failure_reported = True

            else:

                self.temperature += random.uniform(-0.5, 0.5)
                self.vibration += random.uniform(-0.05, 0.05)
                self.rpm += random.randint(-5, 5)
                self.current += random.uniform(-0.2, 0.2)

            self.pressure += random.uniform(-0.05, 0.05)

        # Keep sensor values within sensible limits
        self.temperature = max(40, min(120, self.temperature))
        self.vibration = max(0.5, min(15, self.vibration))
        self.rpm = max(0, min(2000, self.rpm))
        self.current = max(0, min(30, self.current))
        self.pressure = max(0, min(12, self.pressure))

        reading = {
            "machine_id": self.machine_id,
            "plant_id": self.plant_id,
            "temperature_c": round(self.temperature, 2),
            "vibration_mm_s": round(self.vibration, 2),
            "rpm": self.rpm,
            "current_a": round(self.current, 2),
            "pressure_bar": round(self.pressure, 2),
            "health": round(self.health, 2),
            "status": self.status,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        return reading, events
