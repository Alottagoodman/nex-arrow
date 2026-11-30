#!/usr/bin/env python3
"""
converge_nex_arrow.py - Turnkey Convergence & Packaging Harness.
Enforces the Trinity's PyPI ecosystem: installs nex-init, purges redundant rcti_router.py shims,
recompiles C11 16 MiB lock-free core, executes acceptance tests, and validates demo_live.py.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent
COMP_DIR = REPO_DIR / "nex_arrow_components"
LIB_SO = COMP_DIR / "libnex_arrow.so"
C_SRC = COMP_DIR / "ring.c"

print("[1/5] Purging deprecated rcti_router.py / nex_init.py shims...")
for stale in [
    REPO_DIR / "nex_init.py",
    REPO_DIR / "rcti_router.py",
    COMP_DIR / "rcti_router.py",
]:
    if stale.is_file():
        stale.unlink()
        print(f"      Removed {stale.name}")

print("\n[2/5] Verifying 'nex-init' from PyPI...")
try:
    import nex_init
    print(f"      Found nex-init at {nex_init.__file__}")
except ImportError:
    print("      nex-init not installed. Installing via uv / pip...")
    cmd = [sys.executable, "-m", "pip", "install", "nex-init>=0.1.0"]
    subprocess.run(cmd, check=True)
    print("      Installed nex-init successfully.")

print(f"\n[3/5] Recompiling C11 native shared library (16 MiB slots) at {LIB_SO}...")
compile_cmd = [
    "cc",
    "-std=c11",
    "-D_POSIX_C_SOURCE=200809L",
    "-O3",
    "-fPIC",
    "-shared",
    f"-I{COMP_DIR}",
    str(C_SRC),
    "-o",
    str(LIB_SO),
]
subprocess.run(compile_cmd, check=True)
print(f"      Compiled {LIB_SO.name} ({LIB_SO.stat().st_size:,} bytes)")

print("\n[4/5] Executing acceptance test matrix...")
test_env = os.environ.copy()
test_env["NEX_ARROW_LIB"] = str(LIB_SO)
test_env["PYTHONPATH"] = str(REPO_DIR)

test_proc = subprocess.run(
    [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"],
    cwd=str(REPO_DIR),
    env=test_env,
    text=True,
)
if test_proc.returncode != 0:
    sys.exit(test_proc.returncode)

print("\n[5/5] Running end-to-end multi-process benchmark (demo_live.py)...")
demo_proc = subprocess.run(
    [sys.executable, str(REPO_DIR / "demo_live.py")],
    cwd=str(REPO_DIR),
    env=test_env,
    text=True,
)
if demo_proc.returncode != 0:
    sys.exit(demo_proc.returncode)

print("\n[✓] ALL 5 STAGES CONVERGED CLEANLY. READY FOR DEPLOYMENT.")
