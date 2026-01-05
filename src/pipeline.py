from __future__ import annotations

import argparse
import subprocess
import sys


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Run ETL then analytics for one NYC Taxi month")
    p.add_argument("--month", required=True, help="YYYY-MM, e.g. 2023-07")
    return p.parse_args()


def main() -> None:
    args = parse_args()

    # Run ETL
    code = subprocess.call([sys.executable, "-m", "src.jobs.etl_yellow_taxi", "--month", args.month])
    if code != 0:
        raise SystemExit(code)

    # Run analytics
    code = subprocess.call([sys.executable, "-m", "src.jobs.analytics"])
    raise SystemExit(code)


if __name__ == "__main__":
    main()
