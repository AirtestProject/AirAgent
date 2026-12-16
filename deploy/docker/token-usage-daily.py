"""Run the previous day's token usage refresh at 00:05 in the billing timezone."""

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta
from time import sleep

from billing.time import BILLING_TZ


def next_run(now: datetime) -> datetime:
    """Return today's 00:05 if its minute has not passed, otherwise tomorrow's."""
    scheduled_at = now.replace(hour=0, minute=5, second=0, microsecond=0)
    if now >= scheduled_at + timedelta(minutes=1):
        scheduled_at += timedelta(days=1)
    return scheduled_at


def main() -> None:
    """Wait for each scheduled run and invoke the orchestration billing CLI."""
    for setting in ("PGDB_URL", "WEB_PLATFORM_BASE_URL"):
        if not os.environ.get(setting, "").strip():
            raise SystemExit(f"token-usage-daily: {setting} must be set")

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    scheduled_at = next_run(datetime.now(BILLING_TZ))
    while True:
        logging.info("Next token usage refresh at %s", scheduled_at.isoformat())
        while (delay := (scheduled_at - datetime.now(BILLING_TZ)).total_seconds()) > 0:
            sleep(delay)

        previous_day = (scheduled_at.date() - timedelta(days=1)).isoformat()
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "billing.cli.daily_refresh",
                "--from-logs",
                "--write-daily",
                "--start",
                previous_day,
                "--end",
                previous_day,
            ],
            check=False,
            stdout=subprocess.DEVNULL,
        )
        if result.returncode:
            logging.error(
                "Refresh for %s exited with code %d", previous_day, result.returncode
            )

        scheduled_at = max(
            scheduled_at + timedelta(days=1), next_run(datetime.now(BILLING_TZ))
        )


if __name__ == "__main__":
    main()
