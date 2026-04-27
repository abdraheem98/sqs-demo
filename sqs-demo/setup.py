"""
setup.py — run once before your session to create the SQS queue.

Usage:
    python setup.py
"""

import boto3
import config

sqs = boto3.client("sqs", region_name=config.AWS_REGION)


def create_queue():
    print("\n=== SQS Demo Setup ===\n")

    try:
        resp = sqs.create_queue(
            QueueName=config.QUEUE_NAME,
            Attributes={
                "VisibilityTimeout":        "30",
                "MessageRetentionPeriod":   str(1 * 86400),  # 1 day (demo only)
            }
        )
        url = resp["QueueUrl"]
        print(f"  ✓ Queue created: {url}")

    except sqs.exceptions.QueueNameExists:
        url = sqs.get_queue_url(QueueName=config.QUEUE_NAME)["QueueUrl"]
        print(f"  ✓ Queue already exists: {url}")

    # Verify it's reachable
    attrs = sqs.get_queue_attributes(
        QueueUrl=url,
        AttributeNames=["ApproximateNumberOfMessages"]
    )
    depth = attrs["Attributes"]["ApproximateNumberOfMessages"]
    print(f"  ✓ Current queue depth: {depth} messages")
    print(f"\n  Dashboard → http://localhost:{config.DASHBOARD_PORT}")
    print("\n  Run order:")
    print("    Terminal 1: python dashboard.py")
    print("    Terminal 2: python consumer.py")
    print("    Terminal 3: python producer.py   ← fire this live on stage\n")


if __name__ == "__main__":
    create_queue()
