# config.py — edit before running

AWS_REGION     = "us-east-1"
AWS_ACCOUNT_ID = "992382462799"  

QUEUE_NAME     = "flash-sale-orders"
QUEUE_URL      = f"https://sqs.{AWS_REGION}.amazonaws.com/{AWS_ACCOUNT_ID}/{QUEUE_NAME}"

# Demo tuning
PRODUCER_ORDERS     = 50      # Total orders fired in the spike
PRODUCER_BURST_RPS  = 20      # Orders per second during spike (feels overwhelming)
CONSUMER_RPS        = 2       # Orders per second the backend can handle (slow + steady)
DASHBOARD_PORT      = 8050    # Browser opens at http://localhost:8050
