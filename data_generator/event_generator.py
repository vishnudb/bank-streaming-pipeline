import json, random, time, uuid
from datetime import datetime, timedelta, timezone

dbutils.widgets.text("catalog", "batch_catalog")
dbutils.widgets.text("landing_path", "")

cat = dbutils.widgets.get("catalog")
landing = dbutils.widgets.get("landing_path")
if not landing:
    raise ValueError("landing_path parameter is required")

#landing = "/Volumes/batch_catalog/bronze/bank/landing"    # your real path
events_dir = f"{landing}/events"
staging_dir = f"{landing}/_staging_events"
dbutils.fs.mkdirs(events_dir)
dbutils.fs.mkdirs(staging_dir)

ACCOUNTS = list(range(1001, 1401))      # accounts that exist in dim_accounts
TYPES = ["CREDIT", "DEBIT"]
STATUSES = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "PENDING"]
CHANNELS = ["ATM", "UPI", "CARD", "NETBANKING"]

def make_event(late=False, bad=False):
    ts = datetime.now(timezone.utc)
    if late:
        ts -= timedelta(minutes=random.randint(6, 9))
    amount = round(random.uniform(10, 90000), 2)
    if bad:
        amount = random.choice([None, -50])
    return {
        "event_id": str(uuid.uuid4()),
        "account_id": random.choice(ACCOUNTS),
        "txn_type": random.choice(TYPES),
        "amount": amount,
        "status": random.choice(STATUSES),
        "channel": random.choice(CHANNELS),
        "event_time": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

def write_batch(events):
    name = f"events_{int(time.time() * 1000)}.json"
    tmp = f"{staging_dir}/{name}"
    with open(tmp, "w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    dbutils.fs.mv(tmp, f"{events_dir}/{name}")     # move in one step so a half-written file is never read
    return name

def run(batches=10, per_batch=20, pause=5):
    previous = []
    for i in range(batches):
        events = [make_event() for _ in range(per_batch)]
        events += [make_event(late=True) for _ in range(2)]          # late events
        events += [make_event(bad=True) for _ in range(1)]           # bad events
        events += random.sample(previous, 2) if previous else []      # duplicates of earlier events
        random.shuffle(events)
        name = write_batch(events)
        previous = events[:]
        print(f"batch {i + 1}: {len(events)} events -> {name}")
        time.sleep(pause)

run(batches=2, per_batch=20, pause=2)      # start small
