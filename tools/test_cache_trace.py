import io
import unittest
from contextlib import redirect_stderr

from cache_trace import FIELD_HEADER, FIELD_ROW_SIZE, HEADER, ROW_SIZE, summarize, token_reuse, trace_rows


def ring(sequences, footer=""):
    data = io.BytesIO()
    data.write((",".join(HEADER + ["seq"]) + "\n").encode())
    for seq in sequences:
        row = f"{seq * 10**9},tokens,1,{seq},hit,100,{seq}"
        data.write((row.ljust(ROW_SIZE - 1) + "\n").encode())
    data.write(footer.encode())
    data.seek(0)
    return data


class TraceTest(unittest.TestCase):
    def test_order(self):
        for size in range(1, 10):
            keys = list(range(21, 21 + size))
            for pos in range(size):
                rows = trace_rows(ring(keys[pos:] + keys[:pos]))
                self.assertEqual([int(row[3]) for row in rows], keys)

    def test_window(self):
        data = ring([7, 8, 6], ",,,,shutdown,0,8\n")
        stats, status = summarize(trace_rows(data), 1, 2)
        self.assertEqual(status, "shutdown")
        self.assertEqual(stats["tokens"]["hit"], 2)

    def test_gaps(self):
        warnings = io.StringIO()
        with redirect_stderr(warnings):
            list(trace_rows(ring([9, 5, 6], ",,,,shutdown,5,12\n")))
        self.assertIn("5 missing events", warnings.getvalue())

    def test_empty(self):
        self.assertEqual(list(trace_rows(ring([]))), [])

    def test_legacy(self):
        data = io.BytesIO(b"unix_ns,layer,bucket,key,event,bytes\n1,tokens,1,7,hit,12\n,,,,limit,\n")
        stats, status = summarize(trace_rows(data), 0, None)
        self.assertEqual(status, "limit")
        self.assertEqual(stats["tokens"]["hit"], 1)

    def test_field_ring(self):
        f = io.BytesIO()
        f.write((",".join(FIELD_HEADER + ["seq"]) + "\n").encode())
        for seq, event, kind, field in [(4, "hit", "prefix", "b"), (2, "store", "scan", "a%2Cb"),
                                        (3, "hit", "prefix", "a%2Cb")]:
            row = f"{seq},tokens,1,7,{event},100,{kind},200,{field},{seq}".encode()
            f.write(row.ljust(FIELD_ROW_SIZE - 1) + b"\n")
        f.write(b",,,,shutdown,0,,,,4\n")
        f.seek(0)
        rows = list(trace_rows(f))
        self.assertEqual([row[8] for row in rows], ["a,b", "a,b", "b", ""])
        self.assertEqual(token_reuse(rows), {
            ("scan", "a,b", "prefix", "a,b"): 1,
            ("scan", "a,b", "prefix", "b"): 1,
        })

    def test_reuse_previous_format(self):
        rows = [
            "1,tokens,1,7,miss,0,scan,50",
            "2,tokens,1,7,wait,0,exact,1",
            "3,tokens,1,7,store,100,,",
            "4,tokens,1,7,hit,100,prefix,2",
            "5,tokens,2,7,hit,100,prefix,2",
            "6,tokens,1,7,evict,100,,",
            "7,tokens,1,7,store,100,,",
            "8,tokens,1,7,hit,100,prefix,2",
            "9,tokens,1,7,invalidate,100,,",
        ]
        self.assertEqual(token_reuse(row.split(",") for row in rows), {
            ("scan", "", "prefix", ""): 1,
            ("unknown", "", "prefix", ""): 2,
        })

    def test_reuse_missing_event(self):
        with self.assertRaisesRegex(ValueError, "Missing events"):
            list(trace_rows(ring([1, 3]), require_contiguous=True))
