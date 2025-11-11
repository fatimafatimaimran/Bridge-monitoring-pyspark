import argparse
maybe_mkdir(d)


start = datetime.utcnow()
logical_time = start
stop_time = start + timedelta(seconds=duration_seconds) if duration_seconds > 0 else None


# We'll produce rate_per_sec events across all sensors (distributed)
print(f"Starting generator -> {out_dir} rate={rate_per_sec}/s duration={duration_seconds}s flush={flush_interval}s")


buffer = {"temperature": [], "vibration": [], "tilt": []}
produced = 0
try:
while True:
now = datetime.utcnow()
if stop_time and now >= stop_time:
break


# produce events for this second
per_sec = max(1, rate_per_sec)
for _ in range(per_sec):
bridge = random.choice(BRIDGES)
sensor = random.choice(SENSOR_TYPES)
event = gen_event(bridge, sensor, logical_time)
buffer[sensor].append(event)
produced += 1


# flush if interval elapsed
if int(time.time()) % flush_interval == 0:
# write non-empty buffers
if buffer["temperature"]:
flush_chunk(temp_dir, buffer["temperature"])
buffer["temperature"] = []
if buffer["vibration"]:
flush_chunk(vib_dir, buffer["vibration"])
buffer["vibration"] = []
if buffer["tilt"]:
flush_chunk(tilt_dir, buffer["tilt"])
buffer["tilt"] = []


time.sleep(1.0)
logical_time += timedelta(seconds=1)


except KeyboardInterrupt:
print("Interrupted by user")
finally:
# final flush
for s, d in [("temperature", temp_dir), ("vibration", vib_dir), ("tilt", tilt_dir)]:
if buffer[s]:
flush_chunk(d, buffer[s])
print(f"Done. Produced ~{produced} events")




if __name__ == "__main__":
ap = argparse.ArgumentParser()
ap.add_argument("--out", default="./streams", help="output root for streams")
ap.add_argument("--rate", type=int, default=1, help="events per second (approx)")
ap.add_argument("--duration", type=int, default=60, help="total run seconds (0 = run indefinitely)")
ap.add_argument("--flush-interval", type=int, default=5, help="how often (s) to write chunk files")
args = ap.parse_args()
run(args.out, args.rate, args.duration, args.flush_interval)