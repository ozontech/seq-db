import io
import unittest

from cache_bypass import TokenCache, replay
from cache_trace import ACCESS_HEADER, ROW_SIZE, summarize, trace_rows


def trace(events):
    f = io.BytesIO()
    f.write((",".join(ACCESS_HEADER + ["seq"]) + "\n").encode())
    for i, event in enumerate(events, 1):
        row = f"{i * 5_000_000},tokens,{event},{i}"
        f.write((row.ljust(ROW_SIZE - 1) + "\n").encode())
    f.write(f",,,,shutdown,0,,,{len(events)}\n".encode())
    f.seek(0)
    return f


class BypassTest(unittest.TestCase):
    def test_scans_and_point_reads(self):
        f = trace([
            "1,1,miss,0,exact,1",
            "1,1,store,100,,",
            "2,1,miss,0,scan,30",
            "2,1,store,100,,",
            "2,2,miss,0,scan,30",
            "2,2,store,100,,",
            "1,1,evict,100,,",
            "1,1,miss,0,exact,1",
            "1,1,store,100,,",
        ])
        stats, status = summarize(trace_rows(f), 0, None)
        self.assertEqual(status, "shutdown")
        self.assertEqual(stats["tokens"]["miss"], 4)
        f.seek(0)
        observed, baseline, bypass, skipped = replay(f, 200, 30)
        self.assertFalse(skipped)
        self.assertEqual(observed["exact"]["miss"], 2)
        self.assertEqual(baseline["exact"]["miss"], 2)
        self.assertEqual(bypass["exact"]["hit"], 1)
        self.assertEqual(bypass["wide_scan"]["loaded"], 200)
        f.seek(0)
        _, baseline, bypass, _ = replay(f, 200, 31)
        self.assertEqual(baseline, bypass)

    def test_scan_hit_does_not_refresh(self):
        c = TokenCache(200)
        c.read(1, 100, "exact", False)
        c.maintain()
        c.read(2, 100, "exact", False)
        c.read(1, 100, "scan", True)
        c.read(3, 100, "exact", False)
        c.maintain()
        self.assertEqual(c.stats["scan"]["hit"], 1)
        self.assertEqual(set(c.resident), {2, 3})

    def test_wait_invalidation_and_missing_size(self):
        f = trace([
            "1,1,miss,0,scan,20",
            "1,1,wait,0,freq,",
            "1,1,store,100,,",
            "1,1,hit,100,exact,1",
            "1,1,invalidate,100,,",
            "1,1,miss,0,value,",
            "1,2,miss,0,scan,20",
        ])
        _, baseline, bypass, skipped = replay(f, 200, 1)
        self.assertEqual(skipped, {"wait": 1, "unknown_size": 1})
        self.assertEqual(baseline["exact"]["hit"], 1)
        self.assertEqual(bypass["exact"]["miss"], 1)
        for group in (baseline, bypass):
            self.assertEqual(group["value"]["miss"], 1)

    def test_legacy_requires_new_trace(self):
        f = io.BytesIO(b"unix_ns,layer,bucket,key,event,bytes,seq\n")
        with self.assertRaisesRegex(ValueError, "access and candidates"):
            replay(f, 200, 1)
