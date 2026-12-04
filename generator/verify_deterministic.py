#!/usr/bin/env python3
"""
Verify deterministic generation: same seed produces identical output hash.
"""

import hashlib
import json
import subprocess
import sys
from pathlib import Path


def compute_dir_hash(dir_path: Path) -> str:
    """Compute a hash of all CSV files in a directory."""
    hashes = []
    for csv_file in sorted(dir_path.glob("*.csv")):
        with open(csv_file, "rb") as f:
            file_hash = hashlib.sha256(f.read()).hexdigest()
        hashes.append(f"{csv_file.name}:{file_hash}")

    # Also include metadata
    meta_file = dir_path / "generation_metadata.json"
    if meta_file.exists():
        with open(meta_file, "rb") as f:
            meta_hash = hashlib.sha256(f.read()).hexdigest()
        hashes.append(f"generation_metadata.json:{meta_hash}")

    combined = "\n".join(hashes)
    return hashlib.sha256(combined.encode()).hexdigest()


def run_generation(seed: int, scale: str, output_dir: Path) -> bool:
    """Run the generator and return success."""
    cmd = [
        sys.executable, "generate.py",
        "--seed", str(seed),
        "--scale", scale,
        "--output", str(output_dir)
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, cwd=Path(__file__).parent)
    if result.returncode != 0:
        print(f"Generation failed: {result.stderr}")
        return False
    return True


def main():
    seed = 42
    scale = "dev"

    print(f"Verifying deterministic generation with seed={seed}, scale={scale}")

    # First run
    output1 = Path("/tmp/streamforge_gen1")
    if output1.exists():
        import shutil
        shutil.rmtree(output1)

    print("\n=== Run 1 ===")
    if not run_generation(seed, scale, output1):
        print("FAIL: First generation failed")
        sys.exit(1)

    hash1 = compute_dir_hash(output1)
    print(f"Hash 1: {hash1}")

    # Second run
    output2 = Path("/tmp/streamforge_gen2")
    if output2.exists():
        import shutil
        shutil.rmtree(output2)

    print("\n=== Run 2 ===")
    if not run_generation(seed, scale, output2):
        print("FAIL: Second generation failed")
        sys.exit(1)

    hash2 = compute_dir_hash(output2)
    print(f"Hash 2: {hash2}")

    # Compare
    print(f"\n=== Comparison ===")
    print(f"Hash 1: {hash1}")
    print(f"Hash 2: {hash2}")

    if hash1 == hash2:
        print("\n✅ PASS: Deterministic generation verified - same seed produces identical output")
        sys.exit(0)
    else:
        print("\n❌ FAIL: Hashes differ - generation is not deterministic")
        # Show detailed differences
        for csv_file in sorted(output1.glob("*.csv")):
            f2 = output2 / csv_file.name
            if f2.exists():
                with open(csv_file, "rb") as f1, open(f2, "rb") as f2:
                    h1 = hashlib.sha256(f1.read()).hexdigest()
                    h2 = hashlib.sha256(f2.read()).hexdigest()
                    if h1 != h2:
                        print(f"  DIFFER: {csv_file.name} (hash1={h1[:16]}..., hash2={h2[:16]}...)")
        sys.exit(1)


if __name__ == "__main__":
    main()