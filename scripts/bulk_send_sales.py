#!/usr/bin/env python3
"""
bulk_send_sales.py

Sends a configurable number of randomly generated vehicle sales events
to the kafka-sales-pipeline API.

Usage:
    python scripts/bulk_send_sales.py                  # 10 events, default URL
    python scripts/bulk_send_sales.py --count 50
    python scripts/bulk_send_sales.py --count 100 --url http://localhost:8000
    python scripts/bulk_send_sales.py --count 20 --delay 0.5  # 500ms between requests
"""

import argparse
import json
import logging
import random
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta
from uuid import uuid4

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("bulk_sender")

# ---------------------------------------------------------------------------
# Sample data pools
# ---------------------------------------------------------------------------
DEALERSHIP_IDS = [101, 102, 103, 104, 105, 201, 202, 203]

# Realistic-looking VIN patterns (17 chars)
VIN_POOL = [
    "1HGCM82633A123456",
    "2T1BURHE0JC043821",
    "3VWFE21C04M000001",
    "4T1BF3EK8AU123789",
    "5YJSA1DN1DFP12345",
    "1FTFW1ET0EKE12345",
    "JH4KA7650MC012345",
    "1G1ZT51806F100123",
    "WAUDF78E08A123456",
    "1N4AL3AP0JC123456",
    "3CZRU6H75EM700123",
    "1C4RJFAG0JC123456",
    "2HKRM4H71JH600123",
    "KNDJP3A50J7500123",
    "1VWBP7A31DC012345",
]

# Sale price ranges by vehicle segment (min, max)
PRICE_RANGES = [
    (14_000, 22_000),   # economy
    (22_001, 35_000),   # mid-size
    (35_001, 55_000),   # SUV / truck
    (55_001, 95_000),   # luxury
    (95_001, 180_000),  # performance / exotic
]


def random_sale() -> dict:
    """Generate a single randomised sale event."""
    price_min, price_max = random.choice(PRICE_RANGES)
    sale_price = round(random.uniform(price_min, price_max), 2)

    # Random timestamp within the last 90 days
    days_ago = random.randint(0, 90)
    hours_ago = random.randint(0, 23)
    sale_ts = datetime.now(timezone.utc) - timedelta(days=days_ago, hours=hours_ago)

    return {
        "sale_id": str(uuid4()),
        "dealership_id": random.choice(DEALERSHIP_IDS),
        "vin": random.choice(VIN_POOL),
        "sale_price": sale_price,
        "sale_timestamp": sale_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def post_sale(url: str, payload: dict, timeout: int = 10) -> bool:
    """
    POST a sale payload to the API.
    Returns True on success (HTTP 200/202), False otherwise.
    """
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            response_body = resp.read().decode()
            if status in (200, 202):
                logger.info(
                    "OK [%d] sale_id=%s dealership=%s price=%.2f",
                    status,
                    payload["sale_id"],
                    payload["dealership_id"],
                    payload["sale_price"],
                )
                return True
            else:
                logger.warning("Unexpected status %d for sale_id=%s: %s", status, payload["sale_id"], response_body)
                return False
    except urllib.error.HTTPError as exc:
        logger.error("HTTP %d for sale_id=%s: %s", exc.code, payload["sale_id"], exc.read().decode())
        return False
    except urllib.error.URLError as exc:
        logger.error("Connection error for sale_id=%s: %s", payload["sale_id"], exc.reason)
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description="Send random vehicle sales events to the API.")
    parser.add_argument(
        "--count", type=int, default=10,
        help="Number of sale events to send (default: 10)",
    )
    parser.add_argument(
        "--url", default="http://localhost:8000/sales",
        help="API endpoint (default: http://localhost:8000/sales)",
    )
    parser.add_argument(
        "--delay", type=float, default=0.1,
        help="Seconds to wait between requests (default: 0.1)",
    )
    args = parser.parse_args()

    logger.info("Sending %d sale events to %s (delay=%.2fs)", args.count, args.url, args.delay)

    successes = 0
    failures = 0

    for i in range(1, args.count + 1):
        sale = random_sale()
        logger.debug("Event %d/%d: %s", i, args.count, sale)
        if post_sale(args.url, sale):
            successes += 1
        else:
            failures += 1

        if i < args.count and args.delay > 0:
            time.sleep(args.delay)

    logger.info("Done. %d succeeded, %d failed (total: %d).", successes, failures, args.count)
    if failures > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
