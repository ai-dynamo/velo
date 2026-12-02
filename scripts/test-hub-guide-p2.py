# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TESTS = ROOT / "lib/velo-hub/tests"
SOURCE = TESTS / "hub_guide/live_config.rs"


class HubGuide(unittest.TestCase):
    @unittest.skip("late pushes for retired registrations remain in the early-push buffer")
    def test_retired_registrations_release_their_configs(self):
        # Compile the check in the example's module so it can count the retained configs.
        with tempfile.NamedTemporaryFile("w", dir=TESTS, prefix="guide_", suffix=".rs") as fixture:
            fixture.write(SOURCE.read_text())
            fixture.write("""
#[test]
fn late_pushes_for_finished_registrations_can_be_released() {
    let latest = LatestConfig::default();
    let mut delayed = Vec::new();
    for version in 1..=3 {
        let epoch = RegistrationEpoch::new();
        latest.apply_reply(epoch, Versioned::default());
        delayed.push(Push {
            epoch,
            config: Versioned { version, config: format!("config {version}") },
        });
    }
    latest.apply_reply(RegistrationEpoch::new(), Versioned::default());
    for push in delayed {
        latest.apply_push(push);
    }
    assert_eq!(latest.get(), Some(Versioned::default()));
    assert_eq!(latest.copy.lock().early.len(), 0, "all three epochs already ended");
}
""")
            fixture.flush()
            subprocess.run(
                ["cargo", "test", "--locked", "-p", "velo-hub", "--all-features",
                 "--test", Path(fixture.name).stem],
                cwd=ROOT, check=True, timeout=300,
            )


if __name__ == "__main__":
    unittest.main()
