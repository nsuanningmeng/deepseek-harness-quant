"""Exercise opportunity output acceptance with an isolated pipeline and local fixtures."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import yaml

from data import research_pipeline as pipeline
from factors.opportunities import scan


class OpportunityReuseTests(unittest.TestCase):
    target = "2026-12-08"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runtime = self.root / "runtime/research"
        self.runtime.mkdir(parents=True)
        (self.root / "config").mkdir()
        (self.root / "logs").mkdir()
        self.pool = self.root / "logs/opp_pool_20261208_235525.json"
        self.product = {"date": self.target, "n": 1, "stats": {"event": 1},
                        "opportunities": [{"code": "000001.SZ", "score": 71, "risk": "low"}],
                        "pitch": [], "status": "ready"}
        config = yaml.safe_load((pipeline.ROOT / "config/research_pipeline.yaml.example").read_text())
        self.spec = next(spec for spec in config["steps"] if spec["id"] == "opp_pool")
        self.spec.pop("depends")
        self.configure()
        manifest = {"coverage": {"daily": {"end": self.target}},
                    "stages": {"daily": "complete"}, "stage_dates": {"daily": self.target}}
        (self.runtime / "bootstrap-manifest.json").write_text(json.dumps(manifest))
        self.enterContext(patch.object(pipeline, "ROOT", self.root))
        self.enterContext(patch.object(pipeline, "RUNTIME", self.runtime))
        self.enterContext(patch("paperlive.config.load_config", return_value={"broker": {"initial_cash": 50000}}))

    def configure(self):
        config = {"required_inputs": ["daily"], "steps": [self.spec]}
        (self.root / "config/research_pipeline.yaml").write_text(yaml.safe_dump(config))

    def put_old_pool(self):
        self.pool.write_text(json.dumps(self.product))
        os.utime(self.pool, (1, 1))

    def run_step(self, producer):
        with patch.object(pipeline.subprocess, "run", side_effect=producer) as execute:
            state = pipeline.run()
        execute.assert_called_once()
        return state["steps"][0]

    def test_successful_subprocess_without_output_confirmation_fails_on_old_pool(self):
        self.put_old_pool()
        step = self.run_step(lambda *args, **kw: subprocess.CompletedProcess(args, 0))
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["evidence"], [])

    def test_subprocess_failure_cannot_accept_existing_or_fresh_product(self):
        def fail(command, **kw):
            self.pool.write_text(json.dumps(self.product))
            return subprocess.CompletedProcess(command, 1)

        self.put_old_pool()
        step = self.run_step(fail)
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["returncode"], 1)
        self.assertEqual(step["evidence"], [])

    def scan_step(self, output, *, after_scan=None):
        def produce(command, **kw):
            receipt_path = Path(command[command.index("--pipeline-receipt") + 1])
            previous_hash = (command[command.index("--verified-sha256") + 1]
                             if "--verified-sha256" in command else None)
            with patch.object(scan, "BASE", self.root), patch.object(scan, "OUT", output):
                scan._save_pool(self.product, pipeline_receipt=receipt_path,
                                verified_sha256=previous_hash)
            if after_scan:
                after_scan(receipt_path)
            return subprocess.CompletedProcess(command, 0)

        step = self.run_step(produce)
        self.assertEqual(step.get("returncode"), 0, step.get("error"))
        return step

    def certify_pool(self):
        step = self.scan_step(self.pool)
        self.assertEqual(step["status"], "success", step.get("error"))
        self.assertEqual(step["evidence"][0]["data_date"], self.target)
        os.utime(self.pool, (1, 1))
        return step["evidence"][0]

    def test_same_date_verified_unchanged_pool_reuses_original_file_and_digest(self):
        proof = self.certify_pool()
        old_mtime = self.pool.stat().st_mtime_ns
        step = self.scan_step(self.pool.with_name("opp_pool_next.json"))
        self.assertEqual(step["status"], "success", step.get("error"))
        self.assertEqual(list(self.pool.parent.glob("opp_pool_*.json")), [self.pool])
        self.assertEqual(self.pool.stat().st_mtime_ns, old_mtime)
        evidence = step["evidence"][0]
        self.assertEqual(evidence["path"], proof["path"])
        self.assertEqual(evidence["sha256"], proof["sha256"])
        self.assertEqual(evidence["rows"], 1)
        self.assertIs(evidence["reused"], True)

    def test_same_content_with_missing_prior_proof_is_republished_and_verified(self):
        self.certify_pool()
        state_file = self.runtime / "pipeline-state.json"
        state = json.loads(state_file.read_text())
        state["status"] = "incomplete"
        state["steps"][0].update(status="failed", evidence=[])
        state_file.write_text(json.dumps(state))
        output = self.pool.with_name("opp_pool_retry.json")
        step = self.scan_step(output)
        self.assertEqual(step["status"], "success", step.get("error"))
        self.assertEqual(step["evidence"][0]["path"], str(output.relative_to(self.root)))
        self.assertIs(step["evidence"][0]["reused"], False)
        self.assertEqual(output.read_bytes(), self.pool.read_bytes())
        self.assertEqual(self.pool.stat().st_mtime_ns, 1_000_000_000)

    def test_matching_digest_from_another_target_day_cannot_authorize_reuse(self):
        self.certify_pool()
        previous = self.runtime / "pipeline-state.json"
        state = json.loads(previous.read_text())
        state["data_date"] = "2026-12-07"
        state["steps"][0]["evidence"][0]["data_date"] = "2026-12-07"
        previous.write_text(json.dumps(state))
        output = self.pool.with_name("opp_pool_current_day.json")
        step = self.scan_step(output)
        self.assertEqual(step["status"], "success", step.get("error"))
        self.assertEqual(step["evidence"][0]["path"], str(output.relative_to(self.root)))
        self.assertEqual(output.read_bytes(), self.pool.read_bytes())

    def test_verified_empty_pool_from_an_incomplete_pipeline_can_be_reused(self):
        self.product.update(n=0, stats={}, opportunities=[], status="no_qualifying_signals")
        proof = self.certify_pool()
        previous = self.runtime / "pipeline-state.json"
        state = json.loads(previous.read_text())
        state["status"] = "incomplete"
        state["steps"].append({"id": "downstream", "status": "failed", "returncode": 1, "evidence": []})
        previous.write_text(json.dumps(state))
        step = self.scan_step(self.pool.with_name("opp_pool_empty_retry.json"))
        self.assertEqual(step["status"], "success", step.get("error"))
        result = step["evidence"][0]
        self.assertEqual(result["sha256"], proof["sha256"])
        self.assertEqual(result["rows"], 0)
        self.assertIs(result["reused"], True)

    def test_missing_or_null_receipt_cannot_certify_even_a_fresh_valid_pool(self):
        for name in ("missing", "null"):
            def discard_receipt(path):
                if name == "missing":
                    path.unlink()
                else:
                    path.write_text("null")

            with self.subTest(receipt=name):
                step = self.scan_step(self.pool.with_name(f"opp_pool_{name}.json"),
                                      after_scan=discard_receipt)
                self.assertEqual(step["status"], "failed")
                self.assertEqual(step["evidence"], [])

    def test_risk_change_with_same_codes_and_scores_requires_new_output(self):
        proof = self.certify_pool()
        self.product["opportunities"][0]["risk"] = "high"
        output = self.pool.with_name("opp_pool_risk_change.json")
        step = self.scan_step(output)
        self.assertEqual(step["status"], "success", step.get("error"))
        new_bytes = output.read_bytes()
        self.assertEqual(json.loads(new_bytes)["opportunities"][0]["risk"], "high")
        self.assertEqual(step["evidence"][0]["sha256"], hashlib.sha256(new_bytes).hexdigest())
        self.assertNotEqual(step["evidence"][0]["sha256"], proof["sha256"])

    def test_fresh_timestamp_does_not_certify_wrong_or_absent_pool_content_date(self):
        for day in ("2026-12-07", "2026-12-09", None):
            with self.subTest(day=day):
                if day:
                    self.product["date"] = day
                else:
                    self.product.pop("date")
                # The manifest date must not mask the scan's actual market date.
                self.product["data_date"] = self.target
                step = self.scan_step(self.pool.with_name(f"opp_pool_{day}.json"))
                self.assertEqual(step["status"], "failed")
                self.assertEqual(step["evidence"], [])

    def test_schema_and_error_status_checked_even_with_correct_receipt(self):
        for field, value in (("opportunities", [{}]), ("error", "source incomplete"), ("blocked", True)):
            change = {field: value}
            with self.subTest(change=change), patch.dict(self.product, change):
                step = self.scan_step(self.pool.with_name(f"opp_pool_invalid_{field}.json"))
                self.assertEqual(step["status"], "failed")
                self.assertEqual(step["evidence"], [])

    def test_changed_file_between_scan_and_acceptance_breaks_receipt_binding(self):
        self.certify_pool()

        def tamper(_):
            altered = json.loads(self.pool.read_text())
            altered["opportunities"][0]["risk"] = "modified"
            self.pool.write_text(json.dumps(altered))

        step = self.scan_step(self.pool.with_name("opp_pool_next.json"), after_scan=tamper)
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["evidence"], [])

    def test_reuse_receipt_cannot_substitute_another_file_with_same_bytes(self):
        self.certify_pool()
        replacement = self.pool.with_name("opp_pool_substituted.json")

        def substitute(receipt_path):
            replacement.write_bytes(self.pool.read_bytes())
            receipt = json.loads(receipt_path.read_text())
            receipt["path"] = str(replacement.relative_to(self.root))
            receipt_path.write_text(json.dumps(receipt))

        step = self.scan_step(self.pool.with_name("opp_pool_next.json"), after_scan=substitute)
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["evidence"], [])

    def test_preexisting_file_claimed_as_new_fails_even_with_recent_mtime(self):
        self.certify_pool()

        def claim_new(receipt_path):
            os.utime(self.pool, None)
            receipt = json.loads(receipt_path.read_text())
            receipt["reused"] = False
            receipt_path.write_text(json.dumps(receipt))

        step = self.scan_step(self.pool.with_name("opp_pool_next.json"), after_scan=claim_new)
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["evidence"], [])

    def test_other_producer_does_not_inherit_opportunity_pool_exception(self):
        self.certify_pool()
        self.spec["module"] = "isolated.other_producer"
        self.configure()
        step = self.run_step(lambda *args, **kw: subprocess.CompletedProcess(args, 0))
        self.assertEqual(step["status"], "failed")
        self.assertEqual(step["evidence"], [])
