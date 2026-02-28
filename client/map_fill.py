import hazelcast

MAP_NAME = "demo-map"

def main():
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
    )
    m = client.get_map(MAP_NAME).blocking()

    for k in range(0, 1001):  # 0..1000 inclusive
        m.put(k, f"value-{k}")

    size = m.size()
    print(f"[map_fill] Inserted k:contentReference[oaicite:11]{index=11}', map.size()={size}")

    client.shutdown()

if __name__ == "__main__":
    main()
