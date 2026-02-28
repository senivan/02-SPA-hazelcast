import hazelcast

MAP_NAME = "demo-map"


def main():
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["hz1:5701", "hz2:5701", "hz3:5701"],
    )

    m = client.get_map(MAP_NAME).blocking()

    for k in range(1001):
        m.put(k, f"value-{k}")

    print(f"Inserted 1001 entries. Size = {m.size()}")

    client.shutdown()


if __name__ == "__main__":
    main()
