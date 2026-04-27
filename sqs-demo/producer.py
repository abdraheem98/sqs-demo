"""
producer.py — Terminal 1
Simulates a flash sale: fires PRODUCER_ORDERS orders in a rapid spike.
Run this LIVE on stage after consumer.py and dashboard.py are already running.

Usage:
    python producer.py
"""

import boto3
import json
import time
import random
import uuid
from datetime import datetime, timezone
import config

sqs = boto3.client("sqs", region_name=config.AWS_REGION)

# ANSI colours for terminal drama
RED    = "\033[91m"
GREEN  = "\033[92m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"

PRODUCTS = [
    ("Nike Air Max 2026",   4999),
    ("Sony WH-1000XM6",    24999),
    ("Apple Watch Ultra 3", 89999),
    ("Dyson V16",           59999),
    ("PS5 Slim Bundle",     54999),
    ("OnePlus 13 Pro",      69999),
    ("Bose QC Ultra",       29999),
    ("Samsung 4K 55\"",     49999),
]

CITIES = ["Chennai", "Mumbai", "Delhi", "Bengaluru", "Hyderabad", "Pune", "Kolkata"]


def make_order(i: int) -> dict:
    product, price = random.choice(PRODUCTS)
    qty = random.randint(1, 3)
    return {
        "order_id":    f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "sequence":    i,
        "product":     product,
        "qty":         qty,
        "amount":      price * qty,
        "city":        random.choice(CITIES),
        "customer_id": f"CUST-{random.randint(1000, 9999)}",
        "placed_at":   datetime.now(timezone.utc).isoformat(),
    }


def run():
    total    = config.PRODUCER_ORDERS
    interval = 1.0 / config.PRODUCER_BURST_RPS   # seconds between sends

    print(f"\n{BOLD}{RED}🔥 FLASH SALE SPIKE STARTING — {total} orders incoming!{RESET}\n")
    time.sleep(1)

    sent = 0
    failed = 0

    for i in range(1, total + 1):
        order = make_order(i)
        try:
            sqs.send_message(
                QueueUrl=config.QUEUE_URL,
                MessageBody=json.dumps(order),
                MessageGroupId="orders",               # FIFO group (ignored for standard queue)
            ) if "fifo" in config.QUEUE_NAME else \
            sqs.send_message(
                QueueUrl=config.QUEUE_URL,
                MessageBody=json.dumps(order),
            )

            sent += 1
            bar   = "█" * int((i / total) * 30)
            pct   = int((i / total) * 100)

            print(
                f"  {GREEN}✓ Sent{RESET} #{i:02d}  "
                f"{CYAN}{order['order_id']}{RESET}  "
                f"{order['product'][:22]:<22}  "
                f"{YELLOW}₹{order['amount']:,}{RESET}  "
                f"[{bar:<30}] {pct}%"
            )

        except Exception as e:
            failed += 1
            print(f"  {RED}✗ FAILED #{i}: {e}{RESET}")

        time.sleep(interval)

    print(f"\n{BOLD}{'─'*65}{RESET}")
    print(f"  {GREEN}✓ Sent   : {sent} orders{RESET}")
    if failed:
        print(f"  {RED}✗ Failed : {failed} orders{RESET}")
    print(f"\n  {YELLOW}⚡ Queue is now absorbing the spike.{RESET}")
    print(f"  Watch the dashboard → http://localhost:{config.DASHBOARD_PORT}")
    print(f"  Consumer is draining at {config.CONSUMER_RPS} orders/sec (steady)\n")


if __name__ == "__main__":
    run()
