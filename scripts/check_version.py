"""Check that every version matches, and matches the release tag when one is given."""

import json
import re
import sys
import tomllib
from pathlib import Path

root = Path(__file__).parent.parent
versions = {
    "pyproject.toml": tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"],
    "server.json": json.loads((root / "server.json").read_text())["version"],
    "__init__.py": re.search(r'__version__ = "([^"]+)"', (root / "src/rally_mcp/__init__.py").read_text())[1],
}
if len(sys.argv) > 1:
    versions["tag"] = sys.argv[1].removeprefix("v")
print(versions)
sys.exit(len(set(versions.values())) != 1)
