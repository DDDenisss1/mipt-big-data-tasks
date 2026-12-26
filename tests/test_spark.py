"""Optional Spark integration tests; requires PySpark 3.5.3 and Java 17."""
import importlib.util
import os
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def module(path):
    spec = importlib.util.spec_from_file_location("spark_under_test", ROOT / path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark not installed")
class SparkIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        cls.spark = (SparkSession.builder.master("local[2]").appName("PortfolioTests")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_bfs(self):
        path = str(ROOT / "03-spark/task1/data_twitter_sample.txt")
        df = module("03-spark/task1/task1_df.py")
        rdd = module("03-spark/task1/task1_rdd.py")
        for func, context in [(df.shortest_path, self.spark),
                              (rdd.shortest_path, self.spark.sparkContext)]:
            self.assertEqual(func(context, path, 12, 34, 2), [12, 90, 34])
            self.assertEqual(func(context, path, 12, 12, 2), [12])
            self.assertIsNone(func(context, path, 12, 999, 2))

    def test_collocations(self):
        f = module("03-spark/task2/task2_df.py")
        with tempfile.TemporaryDirectory() as directory:
            articles = pathlib.Path(directory) / "articles.tsv"
            stop = pathlib.Path(directory) / "stop.txt"
            articles.write_text("1\tNew and York\n2\tNew York\n3\tLos Angeles\n")
            stop.write_text("and\n")
            self.assertEqual(f.calculate_collocations(self.spark, str(articles), str(stop), 2), ["new_york"])
            articles.write_text("1\tHello\n")
            self.assertEqual(f.calculate_collocations(self.spark, str(articles), str(stop), 1), [])


if __name__ == "__main__":
    unittest.main()
