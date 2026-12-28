import argparse
import csv
import sys
from collections import Counter, defaultdict
from urllib.parse import unquote


HEADER = ["unix_ns", "layer", "bucket", "key", "event", "bytes"]
ACCESS_HEADER = HEADER + ["access", "candidates"]
FIELD_HEADER = ACCESS_HEADER + ["field"]
ROW_SIZE = 96
FIELD_ROW_SIZE = 128


def trace_rows(f, *, require_contiguous=False):
    header = f.readline().decode().strip().split(",")
    if header in (HEADER, ACCESS_HEADER, FIELD_HEADER):
        yield from csv.reader(line.decode() for line in f)
        return
    if header not in (HEADER + ["seq"], ACCESS_HEADER + ["seq"], FIELD_HEADER + ["seq"]):
        raise ValueError("Invalid cache trace header")

    has_field = header == FIELD_HEADER + ["seq"]
    row_size = FIELD_ROW_SIZE if has_field else ROW_SIZE
    offset = f.tell()
    count, remainder = divmod(f.seek(0, 2) - offset, row_size)
    footer = None
    if remainder:
        f.seek(offset + count * row_size)
        footer = f.read(remainder).decode().strip().split(",")
        if len(footer) != len(header) or footer[4] != "shutdown":
            raise ValueError("Incomplete cache trace row")

    def sequence(index):
        f.seek(offset + index * row_size)
        return int(f.read(row_size).rsplit(b",", 1)[-1])

    first = 0
    if count:
        last_seq = sequence(count - 1)
        high = count - 1
        while first < high:
            mid = (first + high) // 2
            if sequence(mid) > last_seq:
                first = mid + 1
            else:
                high = mid

    previous = None
    missing = 0
    for start, end in ((first, count), (0, first)):
        f.seek(offset + start * row_size)
        for _ in range(start, end):
            line = f.read(row_size)
            if len(line) != row_size or not line.endswith(b"\n"):
                raise ValueError("Incomplete cache trace row")
            row = line.decode().split(",")
            if len(row) != len(header):
                raise ValueError("Invalid cache trace row")
            seq = int(row.pop())
            if has_field and "%" in row[8]:
                row[8] = unquote(row[8])
            if previous is not None:
                if seq <= previous:
                    raise ValueError("Invalid sequence order, use a stable copy of the trace")
                if require_contiguous and seq != previous + 1:
                    raise ValueError("Missing events prevent reliable attribution of cache hits")
                missing += seq - previous - 1
            previous = seq
            yield row

    if footer and previous is not None:
        missing += int(footer[-1]) - previous
    if missing:
        print(f"Warning: {missing} missing events in the retained trace", file=sys.stderr)
    if footer:
        yield ["", "", "", "", "shutdown", ""] + [""] * (len(header) - 7)


def token_reuse(rows):
    pending = {}
    resident = {}
    hits = Counter()
    unknown = ("unknown", "")
    for row in rows:
        if row[1] != "tokens":
            continue
        if len(row) < len(ACCESS_HEADER):
            raise ValueError("Reuse analysis requires a trace with access types")
        identity = (int(row[2]) << 32) | int(row[3])
        event = row[4]
        access = row[6]
        field = row[8] if len(row) == len(FIELD_HEADER) else ""
        if event == "miss":
            resident.pop(identity, None)
            pending[identity] = (access, field)
        elif event == "store":
            source = pending.pop(identity, unknown)
            resident[identity] = (access, field) if access else source
        elif event in ("evict", "invalidate"):
            pending.pop(identity, None)
            resident.pop(identity, None)
        elif event == "hit":
            hits[(*resident.get(identity, unknown), access, field)] += 1
    return hits


def summarize(rows, skip, duration):
    start = None
    status = "unfinished"
    stats = defaultdict(Counter)
    requests = defaultdict(Counter)
    resident = {}
    for row in rows:
        timestamp, layer, bucket, key, event, size = row[:6]
        if not timestamp:
            status = event
            break
        if start is None:
            start = int(timestamp)
        elapsed = (int(timestamp) - start) / 1e9 - skip
        if elapsed < 0 or (duration is not None and elapsed >= duration):
            continue
        identity = (int(bucket) << 32) | int(key)
        counts = stats[layer]
        counts[event] += 1
        if event in ("hit", "miss", "wait"):
            requests[layer][identity] += 1
        if event == "store":
            resident[identity] = False
        elif event == "hit" and identity in resident:
            resident[identity] = True
        elif event == "invalidate":
            resident.pop(identity, None)
        elif event == "evict" and identity in resident:
            counts["completed"] += 1
            counts["evicted_bytes"] += int(size)
            if not resident.pop(identity):
                counts["unused"] += 1
                counts["unused_bytes"] += int(size)
    for layer, counts in stats.items():
        counts["unique"] = len(requests[layer])
        counts["once"] = sum(n == 1 for n in requests[layer].values())
    return stats, status


def ratio(part, total):
    return f"{part / total:.2%}" if total else "-"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("file")
    parser.add_argument("--skip", type=float, default=0, help="seconds to skip")
    parser.add_argument("--duration", type=float, help="seconds to analyze after skip")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--reuse", action="store_true", help="group tokens hits by loading and reading access and field")
    output.add_argument("--csv", action="store_true", help="print all events in chronological order")
    args = parser.parse_args()
    if (args.csv or args.reuse) and (args.skip or args.duration is not None):
        parser.error("--csv and --reuse use the entire trace")
    with open(args.file, "rb") as f:
        rows = trace_rows(f, require_contiguous=args.reuse)
        if args.reuse:
            try:
                hits = token_reuse(rows)
            except ValueError as err:
                parser.error(str(err))
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(["load_access", "load_field", "hit_access", "hit_field", "hits"])
            for pair, count in hits.most_common():
                writer.writerow([*pair, count])
            return
        if args.csv:
            writer = csv.writer(sys.stdout, lineterminator="\n")
            header = f.readline().decode().strip().split(",")
            f.seek(0)
            writer.writerow(header[:-1] if header[-1] == "seq" else header)
            writer.writerows(rows)
            return
        stats, status = summarize(rows, args.skip, args.duration)
    print(f"Trace end: {status}", file=sys.stderr)
    print("layer requests hit miss wait unique once evicted unused unused_bytes")
    for layer, c in sorted(stats.items()):
        total = c["hit"] + c["miss"] + c["wait"]
        print(layer, total, ratio(c["hit"], total), ratio(c["miss"], total),
              ratio(c["wait"], total), c["unique"], ratio(c["once"], c["unique"]),
              c["completed"], ratio(c["unused"], c["completed"]),
              ratio(c["unused_bytes"], c["evicted_bytes"]))


if __name__ == "__main__":
    main()
