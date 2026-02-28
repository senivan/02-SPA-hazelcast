import time
import multiprocessing as mp
import hazelcast

QNAME = "bounded-q"

def producer():
    client = hazelcast.HazelcastClient(cluster_name="dev", cluster_members=["127.0.0.1:5701"])
    q = client.get_queue(QNAME).blocking()

    for i in range(1, 101):
        q.put(i)
        print(f"[producer] put {i}")
    client.shutdown()

def consumer(name: str):
    client = hazelcast.HazelcastClient(cluster_name="dev", cluster_members=["127.0.:contentReference[oaicite:29]{index=29}t_queue(QNAME).blocking()

    while True:
        item :contentReference[oaicite:30]{index=30} item is available
        print(f"[consumer-{name}] got {it:contentReference[oaicite:31]{index=31}
      :contentReference[oaicite:32]{index=32}break
    client.shutdown()

def fill_without_consumers():
    client = hazelcast.HazelcastClient(cl:contentReference[oaicite:33]{index=33}mbers=["127.0.0.1:5701"])
    q = client.get_queue(QNAME).blocking()

    for i in range(1, 50):
        ok = q.offer(i)
        print(f"[no-consumers] offer {i} -> {ok}")
        if not ok:
            break

    client.shutdown()

def main():
    print("=== Demo A: 1 producer, 2 consumers ===")
    p1 = mp.Process(target=producer)
    c1 = mp.Process(target=consumer, args=("A",))
    c2 = mp.Process(target=consumer, args=("B",))

    c1.start(); c2.start()
    time.sleep(1)
    p1.start()

    p1.join(); c1.join(); c2.join()

    print("\n=== Demo B: behavior when queue fills and nobody reads ===")
    fill_without_consumers()

if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    main()
