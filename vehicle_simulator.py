"""
Mini Big Loop — Vehicle Telemetry Producer
==========================================
INTERVIEW CONTEXT:
  This script represents an ECU (Electronic Control Unit) / vehicle edge node.
  In a real fleet system, each vehicle has multiple ECUs that generate CAN bus
  signals (speed, torque, battery state, etc.). These are aggregated at the
  vehicle gateway and uploaded to the cloud ingestion layer in near-real-time.

  Here we simulate that entire edge layer with a single Python process,
  sending JSON payloads to Kafka exactly as a cloud gateway would.

Architecture position:
  [VEHICLE ECU] → [Kafka Producer] → [Kafka Topic: vehicle-telemetry]
"""

import json
import time
import random
import math
import signal
import sys
from datetime import datetime, timezone

try:
    from kafka import KafkaProducer
    from kafka.errors import NoBrokersAvailable, KafkaError
except ImportError:
    print("ERROR: kafka-python not installed. Run: pip install kafka-python")
    sys.exit(1)

# ── Configuration ──────────────────────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
TOPIC = "vehicle-telemetry"          # One topic per vehicle class — mirrors Big Loop topic naming
VEHICLE_ID = "EV-001"
SEND_INTERVAL_SEC = 1.0              # 1 Hz telemetry rate (real ECUs can do 100+ Hz on CAN bus)

# ── Sensor state (smooth physical model) ──────────────────────────────────────
class VehicleState:
    """
    Maintains a realistic physical model of the vehicle's sensor readings.
    Real ECUs read from actual sensors; here we simulate the same signal
    characteristics: smooth acceleration/deceleration, thermal coupling,
    and gradual battery discharge.
    """
    def __init__(self):
        self.speed_kmh = 0.0
        self.battery_percent = 100.0
        self.temperature_celsius = 20.0  # starts at ambient
        self.odometer_km = 0.0
        self._target_speed = 60.0       # initial cruise target
        self._phase = 0.0               # drives sinusoidal speed variation

    def tick(self, dt: float) -> dict:
        """Advance physics by dt seconds and return a sensor reading dict."""
        self._phase += dt

        # ── Speed: sinusoidal cruise with occasional acceleration events ──
        # Simulates highway driving with mild speed variation (not random jumps)
        base_speed = 80 + 40 * math.sin(self._phase / 30)   # 40–120 km/h wave
        noise = random.gauss(0, 2)                            # sensor noise ±2 km/h
        self.speed_kmh = max(0.0, min(200.0, base_speed + noise))

        # ── Battery: drains faster at higher speed (aero drag ∝ v²) ──
        # Simplified: ~0.008% per second at 80 km/h, up to ~0.02% at 180 km/h
        drain_rate = 0.005 + (self.speed_kmh / 200) * 0.015
        self.battery_percent = max(0.0, self.battery_percent - drain_rate * dt)

        # ── Temperature: rises toward equilibrium set by speed, cools slowly ──
        target_temp = 25 + (self.speed_kmh / 200) * 45   # 25°C idle → 70°C full speed
        thermal_lag = 0.02                                 # °C/s approach rate
        self.temperature_celsius += (target_temp - self.temperature_celsius) * thermal_lag * dt
        self.temperature_celsius = round(self.temperature_celsius + random.gauss(0, 0.3), 2)

        # ── Odometer ──
        self.odometer_km += (self.speed_kmh / 3600) * dt

        return {
            "vehicle_id":           VEHICLE_ID,
            "timestamp":            datetime.now(timezone.utc).isoformat(),
            "speed_kmh":            round(self.speed_kmh, 1),
            "battery_percent":      round(self.battery_percent, 2),
            "temperature_celsius":  self.temperature_celsius,
            "odometer_km":          round(self.odometer_km, 3),
        }


def create_producer() -> KafkaProducer:
    """
    Create a Kafka producer — this is the cloud gateway interface.
    In a real fleet system, the gateway authenticates with the cloud broker via TLS/mTLS;
    here we use plaintext for local demo simplicity.
    """
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # Retry logic mirrors vehicle gateway reliability requirements
        retries=3,
        retry_backoff_ms=500,
        request_timeout_ms=5000,
        acks="all",   # wait for broker acknowledgement — ensures no data loss
    )


def on_send_success(record_metadata):
    """Callback fired on successful delivery — confirms message reached the broker."""
    print(
        f"  ✓ offset={record_metadata.offset:>6} | "
        f"partition={record_metadata.partition}",
        end="\r",
    )


def on_send_error(exc):
    print(f"\nERROR: Failed to deliver message → {exc}")


# ── Graceful shutdown ─────────────────────────────────────────────────────────
_running = True

def _handle_sigint(sig, frame):
    global _running
    print("\n\nShutting down simulator (Ctrl+C received)...")
    _running = False

signal.signal(signal.SIGINT, _handle_sigint)


# ── Main loop ─────────────────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("  Mini Big Loop — Vehicle Telemetry Simulator")
    print(f"  Vehicle: {VEHICLE_ID}  |  Topic: vehicle-telemetry")
    print("=" * 60)
    print(f"Connecting to Kafka at {KAFKA_BROKER} ...")

    try:
        producer = create_producer()
    except NoBrokersAvailable:
        print(
            "\nERROR: Cannot reach Kafka broker at localhost:9092\n"
            "Make sure Docker is running and the broker is up:\n"
            "  docker-compose up -d\n"
            "Then wait ~20 seconds for Kafka to fully start, then retry."
        )
        sys.exit(1)

    print(f"Connected. Streaming telemetry to topic '{TOPIC}' every {SEND_INTERVAL_SEC}s\n")
    print("Press Ctrl+C to stop.\n")

    vehicle = VehicleState()
    msg_count = 0
    last_time = time.monotonic()

    while _running:
        loop_start = time.monotonic()
        dt = loop_start - last_time
        last_time = loop_start

        # Generate sensor reading — equivalent to ECU polling its sensors
        reading = vehicle.tick(dt)
        msg_count += 1

        print(
            f"[{msg_count:>5}] {reading['timestamp']}  "
            f"speed={reading['speed_kmh']:>6.1f} km/h  "
            f"bat={reading['battery_percent']:>6.2f}%  "
            f"temp={reading['temperature_celsius']:>5.1f}°C  ",
            end="",
        )

        # Send to Kafka — this is the gateway → cloud broker upload step
        producer.send(TOPIC, value=reading) \
                .add_callback(on_send_success) \
                .add_errback(on_send_error)

        # Flush every message for the demo so latency stays at 1s
        producer.flush(timeout=2)

        # Precise 1-second interval (account for processing time)
        elapsed = time.monotonic() - loop_start
        sleep_time = max(0.0, SEND_INTERVAL_SEC - elapsed)
        time.sleep(sleep_time)

    producer.close()
    print(f"\nSimulator stopped. Total messages sent: {msg_count}")


if __name__ == "__main__":
    main()
