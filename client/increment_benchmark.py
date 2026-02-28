import time
import multiprocessing as mp
import hazelcast

MAP_NAME = "demo-map"
KEY = "key"
ITERS = 10_000
CLIENTS = 3

def worker(mode: str, start_evt: mp.Event):
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5:contentReference[oaicite:23]{index=23}.0.0.1:5703"],
    )
    m = client.get_map(MAP_NAME).blocking()

    # Ensure key exists
    m.put_if_absent(KEY, 0)

    start_evt.wait()

    if mode == "nolock":
        for _ in range(ITERS):
            v = m.get(KEY)
            m.put(KEY, v + 1)

    elif mode == "pessimistic":
        for _ in range(ITERS):
            m.lock(KEY)
            try:
                v = m.get(KEY)
                m.put(KEY, v + 1)
            finally:
                m.unlock(KEY)

    elif mode == "optimistic":
        for _ in range(ITERS):
            while True:
                old = m.get(KEY)
                new = old + 1
                # CAS: only succeeds if value is still 'old'
                if m.replace_if_same(KEY, old, new):
                    break
    else:
        raise ValueError("mode must be nolock/pessimistic/optimistic")

    client.shutdown()

def run_mode(mode: str):
    # reset key
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
    )
    m = client.get_map(MAP_NAME).blocking()
    m.put(KEY, 0)
    client.shutdown()

    start_evt = mp.Event()
    procs = [mp.Process(target=worker, args=(mode, start_evt)) for _ in range(CLIENTS)]

    for p in procs:
        p.start()

    t0 = time.perf_counter()
    start_evt.set()
    for p in procs:
        p.join()
    t1 = time.perf_counter()

    # read final value
    client = hazelcast.HazelcastClient(
        cluster_name="dev",
        cluster_members=["127.0.0.1:5701", "127.0.0.1:5702", "127.0.0.1:5703"],
    )
    m = client.get_map(MAP_NAME).blocking()
    final_val = m.get(KEY)
    client.shutdown()

    print(f"[{mode}] final={final_val} expected={CLIENTS*ITERS} time_sec={t1-t0:.4f}")

def main():
    for mode in ("nolock", "pessimistic", "optimistic"):
        run_mode(mode)

if __name__ == "__main__":
    mp.set_start_method("spawn", force=True)
    main()
