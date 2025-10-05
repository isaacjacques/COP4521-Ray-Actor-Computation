"""
Name: Isaac Jacques
Date: 2025-10-05
Assignment: Module6 Properly Design and Build a Solution Using Ray Actors
Due Date: 2025-09-24
About this project: A script that uses ray actors to compute the Leibniz Alternating Harmonic Series (see readme)
Assumptions:
All work below was performed by Isaac Jacques
"""
import sys
import math
import ray

@ray.remote
class ChunkWorker:
    def compute(self, start_k, end_k):
        s = 0.0
        for k in range(start_k, end_k + 1):
            s += ((-1) ** (k + 1)) / (2 * k - 1)
        return s

def make_ranges(n_terms, n_parts):
    base = n_terms // n_parts
    rem = n_terms % n_parts
    r = []
    start = 1
    for i in range(n_parts):
        size = base + (1 if i < rem else 0)
        end = start + size - 1
        r.append((start, end))
        start = end + 1
    return r

def main():
    #Default args 1000 elements and 4 Ray actors
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
    n_actors = int(sys.argv[2]) if len(sys.argv) > 2 else 4

    ray.init(ignore_reinit_error=True, log_to_driver=False)

    ranges = make_ranges(n, n_actors)
    workers = [ChunkWorker.remote() for _ in range(n_actors)]
    futures = [w.compute.remote(a, b) for w, (a, b) in zip(workers, ranges)]
    total = sum(ray.get(futures))

    print(f"Terms: {n}")
    print(f"Actors: {n_actors}")
    print(f"Series sum ≈ {total}")
    print(f"π/4        ≈ {math.pi / 4}")
    print(f"Absolute error: {abs(total - math.pi / 4)}")

if __name__ == "__main__":
    main()