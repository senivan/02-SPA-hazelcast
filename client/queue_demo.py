import multiprocessing as mp
import hazelcast

QUEUE_NAME = "bounded-q"
STOP = -1


def make_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["hz1:5701", "hz2:5701", "hz3:5701"],
    )


def clear_queue():
    client = make_client()
    q = client.get_queue(QUEUE_NAME).blocking()

    while True:
        item = q.poll()
        if item is None:
            break

    client.shutdown()


def producer():
    client = make_client()
    q = client.get_queue(QUEUE_NAME).blocking()

    for i in range(1, 101):
        q.put(i)
        print(f"[producer] put {i}", flush=True)

    q.put(STOP)
    q.put(STOP)

    client.shutdown()


def consumer(name: str):
    client = make_client()
    q = client.get_queue(QUEUE_NAME).blocking()

    while True:
        item = q.take()
        if item == STOP:
            print(f"[consumer {name}] stop", flush=True)
            break
        print(f"[consumer {name}] got {item}", flush=True)

    client.shutdown()


def queue_full_demo():
    client = make_client()
    q = client.get_queue(QUEUE_NAME).blocking()

    print("\nQueue full demo:", flush=True)
    for i in range(1, 21):
        ok = q.offer(i)
        print(f"offer({i}) -> {ok}", flush=True)
        if not ok:
            break

    client.shutdown()


def main():
    clear_queue()

    producer_process = mp.Process(target=producer)
    consumer_a = mp.Process(target=consumer, args=("A",))
    consumer_b = mp.Process(target=consumer, args=("B",))

    consumer_a.start()
    consumer_b.start()
    producer_process.start()

    producer_process.join()
    consumer_a.join()
    consumer_b.join()

    clear_queue()
    queue_full_demo()


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    main()
