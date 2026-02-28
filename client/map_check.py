import hazelcast

MAP_NAME = "demo-map"

def main():
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.:contentReference[oaicite:13]{index=13}lient.get_map(MAP_NAME).blocking()

    missing = 0
    for k in range(0, 1001):
        v = m.get(k)
        if v is None:
            missing += 1

    print(f"[map_check] missing={missing} out of 1001 keys in '{MAP_NAME}'")
    client.shutdown()

if __name__ == "__main__":
    main()
