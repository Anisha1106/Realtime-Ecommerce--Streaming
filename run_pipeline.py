
import subprocess
import sys

STAGES = [
    ("Silver Transformation", "spark_app/silver_transformation.py"),
    ("Gold Analytics", "spark_app/gold_analytics.py"),
    ("Data Quality Validation", "spark_app/data_quality.py"),
]

for stage_name, script_path in STAGES:
    print(f"\n{'=' * 50}")
    print(f"Starting: {stage_name}")
    print(f"{'=' * 50}")

    result = subprocess.run(
        [sys.executable, script_path],
        check=False
    )

    if result.returncode != 0:
        print(f"\nPipeline stopped: {stage_name} failed.")
        sys.exit(result.returncode)

print("\n========================================")
print("PIPELINE EXECUTION COMPLETED SUCCESSFULLY")
print("========================================")
