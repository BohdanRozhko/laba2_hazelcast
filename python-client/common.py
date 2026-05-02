import hazelcast
import time

client = hazelcast.HazelcastClient(
    cluster_name="lab-cluster",
    cluster_members=[
        "localhost:5701",
        "localhost:5702",
        "localhost:5703",
    ]
)

lock = client.cp_subsystem.get_lock("lock").blocking()
iteration = client.cp_subsystem.get_atomic_long("iteration").blocking()
counter_map = client.get_map("counter-map").blocking()

TARGET = 100_000


def run(service_name):
    print(f"{service_name} started")

    last_heartbeat = time.time()

    while True:
        start = time.time()

        print(f"[{service_name}] waiting lock")
        lock.lock()

        try:
            print(f"[{service_name}] acquired lock")

            i = iteration.get()

            if i >= TARGET:
                print(f"{service_name} DONE at i={i}")
                break

            value = counter_map.get("value") or 0
            value += 1

            counter_map.put("value", value)
            iteration.increment_and_get()

            print(f"{service_name} i={i} value={value}")

            # heartbeat
            now = time.time()
            if now - last_heartbeat > 1:
                print(f"[{service_name}] still alive")
                last_heartbeat = now

            time.sleep(0.005)

        finally:
            print(f"[{service_name}] releasing lock")
            lock.unlock()
            print(f"[{service_name}] iteration took {time.time() - start:.4f}s")

    client.shutdown()
