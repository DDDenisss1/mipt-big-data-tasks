"""Service-free regression checks for the portfolio code."""
import importlib.util
import pathlib
import subprocess
import sys
import unittest
from types import SimpleNamespace

ROOT = pathlib.Path(__file__).resolve().parents[1]


def module(path):
    spec = importlib.util.spec_from_file_location("under_test", ROOT / path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def streaming_pipeline(task, content):
    path = ROOT / "01-mapreduce" / task
    for name in ("mapper1.py", "reducer1.py", "mapper2.py", "reducer2.py"):
        content = subprocess.run([sys.executable, str(path / name)], input=content,
                                 text=True, capture_output=True, check=True).stdout
        if name.startswith("mapper"):
            content = "".join(sorted(content.splitlines(keepends=True)))
    return content.splitlines()


class MapReduceTest(unittest.TestCase):
    def test_names(self):
        self.assertEqual(streaming_pipeline("task1", "1\tLondon London Berlin\n2\tberlin Parisian\n"),
                         ["london\t2", "parisian\t1"])

    def test_empty(self):
        self.assertEqual(streaming_pipeline("task1", ""), [])

    def test_sessions(self):
        sample = (ROOT / "01-mapreduce/task2/minecraft-server-logs_part.txt").read_text()
        self.assertEqual(streaming_pipeline("task2", sample), ["demo_alice\t1.5\t2", "demo_bob\t0.0\t1"])


class OffsetTest(unittest.TestCase):
    def test_half_open(self):
        f = module("04-realtime & kafka/task5/task5.py")
        limits = {0: (10, 20)}
        self.assertTrue(f.in_range(0, 10, limits))
        self.assertTrue(f.in_range(0, 19, limits))
        self.assertFalse(f.in_range(0, 20, limits))
        self.assertFalse(f.in_range(1, 10, limits))
        self.assertFalse(f.ranges_complete({0: 19}, limits))
        self.assertTrue(f.ranges_complete({0: 20}, limits))

    def test_count_retained_records(self):
        f = module("04-realtime & kafka/task2/task2.py")

        class Consumer:
            def beginning_offsets(self, p): return {x: 10 for x in p}
            def end_offsets(self, p): return {x: 14 for x in p}
            def assign(self, p): self.positions = {}
            def seek(self, p, start): self.positions[p] = start
            def position(self, p): return self.positions[p]
            def poll(self, timeout_ms):
                self.positions[0] = 15
                return {0: [SimpleNamespace(offset=n) for n in (10, 12, 13, 14)]}
            def pause(self, *p): pass

        self.assertEqual(f.count_messages(Consumer(), [0]), 3)


class HBaseTest(unittest.TestCase):
    def test_partial_bucket(self):
        f = module("05-NoSQL/reader.py")
        self.assertEqual(dict(f.count_cells({
            b"weapons:101:demo_a": b"2", b"weapons:110:demo_a": b"1",
            b"weapons:150:demo_b": b"1", b"weapons:151:demo_b": b"9",
        }, 105, 150)), {"demo_a": 1, "demo_b": 1})


if __name__ == "__main__":
    unittest.main()
