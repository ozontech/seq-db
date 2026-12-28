import argparse
from collections import Counter, defaultdict, deque

from cache_trace import ACCESS_HEADER, FIELD_HEADER, ratio, trace_rows


class TokenCache:
    def __init__(self, budget):
        self.budget = budget
        self.generations = deque([{}])
        self.resident = {}
        self.size = 0
        self.current_size = 0
        self.stats = defaultdict(Counter)

    def maintain(self):
        if self.current_size >= self.budget // 20:
            self.generations.append({})
            self.current_size = 0
        if self.size <= self.budget:
            return
        target = min(self.budget, self.size - self.size // 20)
        while self.size > target:
            oldest = self.generations.popleft()
            for key, size in oldest.items():
                del self.resident[key]
                self.size -= size
        if not self.generations:
            self.generations.append({})
            self.current_size = 0

    def invalidate(self, key):
        previous = self.resident.pop(key, None)
        if previous is not None:
            size = previous.pop(key)
            self.size -= size
            if previous is self.generations[-1]:
                self.current_size -= size

    def read(self, key, size, kind, bypass):
        stats = self.stats[kind]
        previous = self.resident.get(key)
        current = self.generations[-1]
        if previous is None:
            stats["miss"] += 1
            stats["loaded"] += size
            if bypass:
                return
            self.size += size
        else:
            stats["hit"] += 1
            if bypass or previous is current:
                return
            del previous[key]
        current[key] = size
        self.resident[key] = current
        self.current_size += size


def replay(f, budget, min_candidates):
    header = f.readline().decode().strip().split(",")
    if header not in (ACCESS_HEADER, ACCESS_HEADER + ["seq"], FIELD_HEADER, FIELD_HEADER + ["seq"]):
        raise ValueError("Replay requires a trace with access and candidates")
    f.seek(0)
    sizes = {}
    for row in trace_rows(f):
        if row[1] == "tokens" and int(row[5]):
            sizes[(int(row[2]) << 32) | int(row[3])] = int(row[5])
    f.seek(0)
    baseline = TokenCache(budget)
    bypass = TokenCache(budget)
    observed = defaultdict(Counter)
    skipped = Counter()
    tick = 5_000_000
    next_tick = None
    for row in trace_rows(f):
        timestamp, layer, bucket, key, event, _, access, candidates = row[:8]
        if not timestamp:
            break
        if next_tick is None:
            next_tick = int(timestamp)
        if layer != "tokens" or event not in ("hit", "miss", "wait", "invalidate"):
            continue
        identity = (int(bucket) << 32) | int(key)
        now = int(timestamp)
        if now >= next_tick:
            baseline.maintain()
            bypass.maintain()
            next_tick += (1 + (now - next_tick) // tick) * tick
        if event == "invalidate":
            baseline.invalidate(identity)
            bypass.invalidate(identity)
            continue
        if event == "wait":
            skipped["wait"] += 1
            continue
        if identity not in sizes:
            skipped["unknown_size"] += 1
            continue
        if not access:
            raise ValueError("Missing tokens access type")
        wide = access == "scan" and int(candidates) >= min_candidates
        kind = "wide_scan" if wide else access
        observed[kind][event] += 1
        baseline.read(identity, sizes[identity], kind, False)
        bypass.read(identity, sizes[identity], kind, wide)
    return observed, baseline.stats, bypass.stats, skipped


def main():
    parser = argparse.ArgumentParser(description="Cold replay of tokens accesses with and without scan admission")
    parser.add_argument("file")
    parser.add_argument("--tokens-mib", type=float, required=True, help="tokens budget in MiB")
    parser.add_argument("--min-candidates", type=int, default=1, help="minimum candidate count per fraction to bypass")
    args = parser.parse_args()
    if args.tokens_mib <= 0 or args.min_candidates <= 0:
        parser.error("Budget and candidate threshold must be positive")
    with open(args.file, "rb") as f:
        try:
            observed, baseline, bypass, skipped = replay(f, int(args.tokens_mib * 2**20), args.min_candidates)
        except ValueError as err:
            parser.error(str(err))
    print("access requests observed_hit baseline_hit bypass_hit baseline_loaded_MiB bypass_loaded_MiB")
    for group in (observed, baseline, bypass):
        group["total"] = sum(group.values(), Counter())
    for name in sorted(observed):
        n = observed[name]["hit"] + observed[name]["miss"]
        print(name, n, *(ratio(group[name]["hit"], n) for group in (observed, baseline, bypass)),
              *(f'{group[name]["loaded"] / 2**20:.2f}' for group in (baseline, bypass)))
    print("Skipped waits", skipped["wait"], "unknown sizes", skipped["unknown_size"])


if __name__ == "__main__":
    main()
