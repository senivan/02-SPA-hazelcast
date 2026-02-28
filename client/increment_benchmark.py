import multiprocessing as mp
import time
import hazelcast

MAP_NAME = "demo-map"
KEY = "counter"
ITERS_PER_CLIENT = 10_000
NUM_CLIENTS = 3


def make_client():
    return hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["hz1:5701", "hz2:5701", "hz3:5701"],
    )


def worker(mode: str, start_event: mp.Event):
    client = make_client()
    m = client.get_map(MAP_NAME).blocking()

    start_event.wait()

    if mode == "nolock":
        for _ in range(ITERS_PER_CLIENT):
            value = m.get(KEY)
            m.put(KEY, value + 1)

    elif mode == "pessimistic":
        for _ in range(ITERS_PER_CLIENT):
            m.lock(KEY)
            try:
                value = m.get(KEY)
                m.put(KEY, value + 1)
            finally:
                m.unlock(KEY)

    elif mode == "optimistic":
        for _ in range(ITERS_PER_CLIENT):
            while True:
                old_value = m.get(KEY)
                new_value = old_value + 1
                if m.replace_if_same(KEY, old_value, new_value):
                    break

    else:
        raise ValueError(f"Unknown mode: {mode}")

    client.shutdown()


def run_mode(mode: str):
    client = make_client()
    m = client.get_map(MAP_NAME).blocking()
    m.put(KEY, 0)
    client.shutdown()

    start_event = mp.Event()
    processes = [
        mp.Process(target=worker, args=(mode, start_event))
        for _ in range(NUM_CLIENTS)
    ]

    for process in processes:
        process.start()

    t0 = time.perf_counter()
    start_event.set()

    for process in processes:
        process.join()

    elapsed = time.perf_counter() - t0

    client = make_client()
    m = client.get_map(MAP_NAME).blocking()
    final_value = m.get(KEY)
    client.shutdown()

    expected = NUM_CLIENTS * ITERS_PER_CLIENT
    print(f"{mode}: final={final_value}, expected={expected}, time={elapsed:.4f}s")


def main():
    for mode in ("nolock", "pessimistic", "optimistic"):
        run_mode(mode)


if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    main()
