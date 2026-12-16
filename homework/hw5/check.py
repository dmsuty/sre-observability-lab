import json
import signal
import sys
import time
from urllib.request import Request, urlopen


def api(path, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    req = Request("http://127.0.0.1:" + path, data, headers or {})
    req.add_header("Content-Type", "application/json")
    with urlopen(req, timeout=4) as response:
        return json.load(response)


def alert():
    groups = api("8880/api/v1/rules")["data"]["groups"]
    return next(r["state"] for g in groups for r in g["rules"]
                if r["name"] == "HighLatencyPayment")


def orders(phase, count=3):
    for _ in range(count):
        rid = f"hw4-{time.time_ns()}"
        start = time.monotonic()
        result = api("8080/api/orders", {"items": [{"product_id": product, "quantity": 1}]},
                     {"X-Session-Token": token, "X-Request-ID": rid})
        ms = (time.monotonic() - start) * 1000
        status = result["order"]["status"]
        print(phase, rid, status, round(ms, 1), flush=True)
        if status != "paid" or ms >= (1950 if phase == "slow" else 500):
            raise RuntimeError("checkout failed or too slow")
        if phase != "slow":
            continue
        before = time.monotonic()
        api("8080/api/products")
        if time.monotonic() - before >= 0.5:
            raise RuntimeError("slow catalog")
        state = alert()
        print("HighLatencyPayment", state)
        if state == "firing":
            break
        if mode != "short":
            time.sleep(max(0, start + 6 - time.monotonic()))
    with urlopen("http://127.0.0.1:8083/metrics", timeout=4) as response:
        for line in response.read().decode().splitlines():
            if line.startswith(("payment_persist_duration_seconds_count",
                                'payment_persist_duration_seconds_bucket{le="1"}')):
                print(line)


def stop(*args):
    raise InterruptedError("time limit")


mode = sys.argv[1] if len(sys.argv) > 1 else "short"
product = int(sys.argv[2]) if len(sys.argv) > 2 else 12
if mode not in ("short", "full", "stop"):
    sys.exit("choose short, full or stop")
chaos = "8083/admin/chaos"
baseline = api(chaos)
if baseline["fail_rate"] or baseline["latency_ms"] or alert() != "inactive":
    sys.exit("check chaos and alerts")
token = api("8080/api/session", {"name": "hw4-demo"})["token"]
orders("normal")
signal.signal(signal.SIGALRM, stop)
signal.signal(signal.SIGTERM, signal.default_int_handler)
try:
    signal.alarm(2 if mode == "stop" else 120)
    api(chaos, {"stage": "db", "latency_ms": 1500, "fail_rate": 0})
    orders("slow", 20 if mode == "full" else 3)
except InterruptedError:
    print("time limit")
finally:
    signal.alarm(0)
    api(chaos, baseline)
if api(chaos) != baseline:
    sys.exit("check chaos settings")
orders("recovered")
