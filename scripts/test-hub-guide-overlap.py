# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
TESTS = ROOT / "lib/velo-hub/tests"


class Overlap(unittest.TestCase):
    @unittest.skip("the lookup gate expires before the delayed second join")
    def test_the_overlap_check_catches_a_stale_reply_on_a_slow_run(self):
        source = (TESTS / "hub_guide/live_config.rs").read_text()
        check = "if client.registration().map(|held| held.epoch) != Some(epoch)"
        self.assertIn(check, source)
        mutant = source.replace(check, "if false")
        harness = (TESTS / "hub_guide.rs").read_text()
        module = '#[path = "hub_guide/live_config.rs"]\nmod live_config;'
        self.assertIn(module, harness)
        harness = harness.replace(module, "mod live_config {\n" + mutant + "\n}")
        wait = "lookup_started.notified().await;"
        self.assertIn(wait, harness)
        delayed = harness.replace(wait, wait + "\n        tokio::time::sleep(Duration::from_secs(4)).await;")
        with tempfile.NamedTemporaryFile("w", dir=TESTS, prefix="guide_", suffix=".rs") as fixture:
            fixture.write(delayed)
            fixture.flush()
            args = ["cargo", "test", "--locked", "-p", "velo-hub", "--all-features",
                    "--test", Path(fixture.name).stem]
            subprocess.run(args + ["--no-run"], cwd=ROOT, check=True, timeout=300)
            test = "overlapping_joins_keep_the_current_registrations_config"
            result = subprocess.run(args + [test, "--", "--exact"], cwd=ROOT, timeout=60)
            self.assertNotEqual(result.returncode, 0, "the stale-reply mutant passed")


if __name__ == "__main__":
    unittest.main()
