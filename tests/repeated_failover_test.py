#!/usr/bin/env python3
"""Run independent election and committed-entry recovery trials."""
import subprocess
import sys
from pathlib import Path

if len(sys.argv) != 2:
    raise SystemExit("usage: repeated_failover_test.py <tickraft_auto_node>")

directory = Path(__file__).resolve().parent
executable = sys.argv[1]
for trial in range(1, 4):
    for scenario in ("auto_cluster_test.py", "client_failover_test.py"):
        print(f"trial={trial} scenario={scenario}", flush=True)
        subprocess.run(
            [sys.executable, str(directory / scenario), executable],
            check=True,
            timeout=25,
        )
print("PASS 3 independent automatic-election and committed-entry failover trials")
