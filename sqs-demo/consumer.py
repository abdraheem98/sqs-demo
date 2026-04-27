"""
consumer.py — Terminal 2
Simulates your backend: processes orders slowly and steadily.
Start this BEFORE producer.py so the audience sees the queue filling up.

Usage:
    python consumer.py
"""

import boto3
import json
import time
import random
from datetime import datetime, timezone
import config

sqs = boto3.client("sqs", region_name=config.AWS_REGION)

# ANSI colours
GREEN  = "\033[92m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BLUE   = "\033[94m"
BOLD   = "\033[1m"
DIM    = "\033[2m"
RESET  = "\033[0m"


def get_queue_depth() -> int:
    try:
        attrs = sqs.get_queue_attributes(
            QueueUrl=config.QUEUE_URL,
            AttributeNames=["ApproximateNumberOfMessages"]
        )
        return int(attrs["Attributes"]["ApproximateNumberOfMessages"])
    except Exception:
        return -1


def process_order(order: dict) -> None:
    """Simulate real work: DB write + notification."""
    time.sleep(random.uniform(0.3, 0.6))   # Realistic processing time


def run():
    interval   = 1.0 / config.CONSUMER_RPS
    processed  = 0
    idle_ticks = 0

    print(f"\n{BOLD}⚙  Order Processor — steady @ {config.CONSUMER_RPS} orders/sec{RESET}")
    print(f"{DIM}   Waiting for orders...{RESET}\n")

    while True:
        try:
            response = sqs.receive_message(
                QueueUrl=config.QUEUE_URL,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=5,        # Long-poll: efficient, no busy loop
                AttributeNames=["All"],
            )
        except Exception as e:
            print(f"  SQS error: {e}")
            time.sleep(5)
            continue

        messages = response.get("Messages", [])

        if not messages:
            idle_ticks += 1
            if idle_ticks % 3 == 0:
                depth = get_queue_depth()
                print(
                    f"  {DIM}[{datetime.now().strftime('%H:%M:%S')}] "
                    f"Queue depth: {depth} — waiting...{RESET}"
                )
            continue

        idle_ticks = 0
        msg    = messages[0]
        order  = json.loads(msg["Body"])
        depth  = get_queue_depth()

        # Simulate processing
        process_order(order)

        # Delete from queue (acknowledge success)
        sqs.delete_message(
            QueueUrl=config.QUEUE_URL,
            ReceiptHandle=msg["ReceiptHandle"]
        )

        processed += 1
        depth_bar  = "█" * min(depth, 40)
        depth_color = (
            "\033[91m" if depth > 30 else   # Red when deep
            YELLOW     if depth > 10 else   # Yellow mid
            GREEN                           # Green when draining
        )

        print(
            f"  {GREEN}✓ [{datetime.now().strftime('%H:%M:%S')}]{RESET}  "
            f"#{processed:03d}  "
            f"{CYAN}{order.get('order_id','?')}{RESET}  "
            f"{order.get('product','?')[:20]:<20}  "
            f"{YELLOW}₹{order.get('amount',0):,}{RESET}  "
            f"Queue: {depth_color}{depth:>3} msgs {depth_bar}{RESET}"
        )

        time.sleep(max(0, interval - 0.45))   # Subtract processing time


if __name__ == "__main__":
    run()
