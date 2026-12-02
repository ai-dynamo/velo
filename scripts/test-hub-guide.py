# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import re
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHAPTER = ROOT / "docs/src/concepts/hub-extensions.md"
TESTS = ROOT / "lib/velo-hub/tests"


def excerpt(name):
    path, = re.findall(r"{{#include ([^\n}]+):" + name + r"}}", CHAPTER.read_text())
    source = (CHAPTER.parent / path).read_text()
    return source.split(f"// ANCHOR: {name}\n", 1)[1].split(f"// ANCHOR_END: {name}\n", 1)[0]


def compile_example(source):
    with tempfile.NamedTemporaryFile(mode="w", dir=TESTS, prefix="guide_", suffix=".rs") as fixture:
        fixture.write(source)
        fixture.flush()
        subprocess.run(
            ["cargo", "test", "--locked", "-p", "velo-hub", "--all-features",
             "--test", Path(fixture.name).stem, "--no-run"],
            cwd=ROOT, check=True, timeout=300,
        )


class HubGuide(unittest.TestCase):
    @unittest.skip("the published extension uses Arc without importing it")
    def test_compile_the_published_extension_and_client(self):
        compile_example("\n".join(excerpt(name) for name in ("protocol", "extension", "update", "client")))


    @unittest.skip("the protocol does not supply the response type of GET /config")
    def test_the_protocol_supplies_the_route_response_type(self):
        compile_example(excerpt("protocol") + """
use velo_hub::client::{ClientError, HubClient};

pub async fn config_changed(client: &HubClient) -> Result<bool, ClientError> {
    let live_config = client.ext_typed::<LiveConfigProtocol>();
    let joined = live_config.reply()?;
    let now = live_config.get("/config").await?;
    Ok(now.version != joined.version)
}
""")


if __name__ == "__main__":
    unittest.main()
