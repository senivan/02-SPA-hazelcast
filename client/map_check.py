import hazelcast

MAP_NAME = "demo-map"


def main():
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["hz1:5701", "hz2:5701", "hz3:5701"],
    )

    m = client.get_map(MAP_NAME).blocking()

    missing = [k for k in range(1001) if m.get(k) is None]

    print(f"Missing keys: {len(missing)}")
    if missing:
        print("First missing keys:", missing[:20])

    client.shutdown()


if __name__ == "__main__":
    main()
