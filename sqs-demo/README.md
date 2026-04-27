# SQS Flash Sale Demo
### Session: Decoupling with SQS — handling order spikes

---

## One-time setup (do this the night before)

```bash
pip install -r requirements.txt
aws configure          # key, secret, region: ap-south-1
```

Edit `config.py`:
```python
AWS_ACCOUNT_ID = "your 12-digit account ID"
```

Create the queue:
```bash
python setup.py
```

---

## On stage — run in this exact order

### Step 1 — Open browser first
```bash
python dashboard.py
```
→ Open http://localhost:8050 on the projector tab

### Step 2 — Start consumer (Terminal 2)
```bash
python consumer.py
```
Show audience: "This is our backend — processing 2 orders/sec. Steady."

### Step 3 — Fire the spike (Terminal 1) ← do this live
```bash
python producer.py
```
50 orders hit the queue at 20/sec.
The dashboard shows the queue depth spike and drain in real time.

---

## What the audience sees

| What | Where | Point to say |
|------|-------|-------------|
| Orders firing fast | Terminal 1 | "50 orders in 2.5 seconds" |
| Consumer chugging steadily | Terminal 2 | "Backend doesn't even notice the spike" |
| Queue depth rising | Dashboard graph | "SQS is the buffer — absorbing the burst" |
| Red panel crashes | Dashboard left | "Without SQS, this service is dead" |
| Green panel steady | Dashboard right | "With SQS, throughput never changes" |
| Depth draining to 0 | Dashboard graph | "Every order processed — nothing lost" |

---

## Config levers for live tuning

In `config.py`:
```python
PRODUCER_ORDERS    = 50    # increase for bigger drama
PRODUCER_BURST_RPS = 20   # faster spike = bigger queue pile-up
CONSUMER_RPS       = 2    # slower consumer = longer drain = more visual impact
```

Recommended for a 10-minute demo: keep defaults.
For a 5-minute demo: set PRODUCER_ORDERS = 30.

---

## Clean up after session
```bash
# Delete the queue (avoids minor AWS charges)
python -c "
import boto3, config
sqs = boto3.client('sqs', region_name=config.AWS_REGION)
sqs.delete_queue(QueueUrl=config.QUEUE_URL)
print('Queue deleted')
"
```
