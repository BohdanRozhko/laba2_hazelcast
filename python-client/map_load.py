import hazelcast

client = hazelcast.HazelcastClient(
    cluster_name="lab-cluster",
    cluster_members=[
        "127.0.0.1:5701",
        "127.0.0.1:5702",
        "127.0.0.1:5703",
    ],
)

m = client.get_map("lab-map").blocking()

for i in range(10000):
    m.put(i, f"val-{i}")

print("DONE: 10k entries")
print("SIZE:", m.size())

client.shutdown()
