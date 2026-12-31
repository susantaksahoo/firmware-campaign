"""Create a campaign, follow it to the end and print a run report (with simulator ground truth)."""
import argparse
import json
import time

import httpx


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--controller", default="http://localhost:8080")
    p.add_argument("--simulator", default="http://localhost:9000")
    p.add_argument("--target-version", default="2.0.0")
    p.add_argument("--current-version", default="1.0.0")
    p.add_argument("--image-url", default="https://images.example.com/gateway-2.0.0.bin")
    p.add_argument("--max-concurrent", type=int, default=200)
    p.add_argument("--failure-threshold", type=float, default=25.0)
    p.add_argument("--poll", type=float, default=15.0)
    p.add_argument("--timeout", type=float, default=3600.0)
    args = p.parse_args()

    http = httpx.Client(timeout=30)
    body = {"targetVersion": args.target_version, "imageUrl": args.image_url,
            "deviceFilter": {"currentVersion": args.current_version},
            "maxConcurrent": args.max_concurrent, "failureThresholdPercent": args.failure_threshold}
    created = http.post(f"{args.controller}/campaigns", json=body)
    created.raise_for_status()
    cid = created.json()["id"]
    print(f"campaign {cid}: {created.json()['totalDevices']} devices")

    start = time.time()
    while True:
        v = http.get(f"{args.controller}/campaigns/{cid}").json()
        active = {k: n for k, n in v["counts"].items() if n}
        print(f"[{time.time() - start:6.0f}s] {v['status']:9} failure={v['failureRatePercent']:5}% {active}")
        done = v["status"] == "COMPLETED" or (v["status"] in ("HALTED", "PAUSED") and v["inFlight"] == 0)
        if done or time.time() - start > args.timeout:
            break
        time.sleep(args.poll)

    print("\n=== campaign ===")
    print(json.dumps(v, indent=2))
    print("\n=== simulator ground truth (/_admin/summary) ===")
    print(json.dumps(http.get(f"{args.simulator}/_admin/summary").json(), indent=2))


if __name__ == "__main__":
    main()
