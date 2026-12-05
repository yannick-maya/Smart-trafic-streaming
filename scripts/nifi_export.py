"""Export the managed NiFi process group to a versioned JSON snapshot.

The snapshot is a convenience artefact for review and for disaster recovery:
``nifi_import.py`` remains the canonical, executable definition of the flow.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from local_env import load_env_file
from nifi_client import NiFiClient

ROOT = Path(__file__).resolve().parents[1]
GROUP_NAME = "lome-smart-traffic"
DEFAULT_OUTPUT = ROOT / "nifi" / "flows" / "lome-smart-traffic.json"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--timeout", type=float, default=180.0)
    args = parser.parse_args(argv)

    load_env_file(ROOT / ".env")
    client = NiFiClient()
    client.wait_until_ready(timeout=args.timeout)
    group = client.find_child_group(client.root_group_id(), GROUP_NAME)
    if group is None:
        raise SystemExit(f"process group {GROUP_NAME!r} not found; run `make nifi-import` first")

    raw = client.export_flow_bytes(group["id"])
    try:
        definition = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"NiFi returned a non-JSON flow export: {exc}") from exc

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(definition, indent=2, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    contents = definition.get("flowContents", definition)
    processors = contents.get("processors") or []
    print(
        f"exported {GROUP_NAME!r} to {args.output.relative_to(ROOT)} ({len(processors)} processors)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
