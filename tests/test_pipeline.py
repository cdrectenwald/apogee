import tempfile
import unittest
from pathlib import Path

from apogee import pipeline


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.original = (pipeline.DATA_DIR, pipeline.DB_PATH, pipeline.LAKE_DIR)
        pipeline.DATA_DIR = Path(cls.tmp.name)
        pipeline.DB_PATH = pipeline.DATA_DIR / "apogee.duckdb"
        pipeline.LAKE_DIR = pipeline.DATA_DIR / "lake"
        cls.result = pipeline.build(seed=42, requests=6_000)

    @classmethod
    def tearDownClass(cls):
        pipeline.DATA_DIR, pipeline.DB_PATH, pipeline.LAKE_DIR = cls.original
        cls.tmp.cleanup()

    def test_exactly_once_effect_and_quarantine(self):
        db = pipeline.connect(read_only=True)
        try:
            raw = db.execute(
                "SELECT count(*) FROM bronze.llm_request_events WHERE NOT quarantine"
            ).fetchone()[0]
            silver = db.execute("SELECT count(*) FROM silver.llm_requests").fetchone()[0]
            distinct = db.execute(
                "SELECT count(DISTINCT request_id) "
                "FROM bronze.llm_request_events WHERE NOT quarantine"
            ).fetchone()[0]
        finally:
            db.close()
        self.assertGreater(raw, silver)
        self.assertEqual(silver, distinct)
        self.assertEqual(self.result.quarantined, 20)

    def test_rollout_regression_is_detected(self):
        incident = pipeline.investigation()["incident"]
        self.assertEqual(incident["prompt_version"], "support-v8")
        self.assertGreater(incident["latency_ratio"], 1.5)
        self.assertGreater(incident["cost_ratio"], 1.4)
        self.assertLess(incident["groundedness_after"], incident["groundedness_before"])

    def test_all_data_audits_pass(self):
        self.assertTrue(all(check["passed"] for check in pipeline.audit()))

    def test_mitigation_quantifies_rollback(self):
        evidence = pipeline.mitigate()
        self.assertEqual(evidence["decision"], "rollback recommended")
        self.assertGreater(evidence["projected_daily_savings_usd"], 0)
        self.assertGreater(evidence["expected_p95_reduction_ms"], 0)

    def test_lake_contains_partitioned_parquet(self):
        bronze_files = list(
            (pipeline.LAKE_DIR / "bronze" / "llm_request_events").rglob("*.parquet")
        )
        gold_files = list(
            (pipeline.LAKE_DIR / "gold" / "agg_model_metrics_5m").rglob("*.parquet")
        )
        self.assertGreater(len(bronze_files), 1)
        self.assertGreater(len(gold_files), 1)


if __name__ == "__main__":
    unittest.main()
