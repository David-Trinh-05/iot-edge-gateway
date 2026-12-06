# Results

Everything below comes from `scripts/demo.py`, which starts a real Mosquitto broker on loopback, two gateway processes with temporary SQLite files, and asserts the outcome (it exits non-zero if any event is missing, duplicated in storage, or if the checks below fail).

Environment of the re-runs: Ubuntu 24.04, Intel i7-13700H, Mosquitto 2.0.18, rustc 1.97.1, Python 3.12.3, debug build, re-run 2026-12-06. CI runs the same script on `ubuntu-latest` on every push.

```bash
cargo build --locked
python3 scripts/demo.py --report demo-report.json            # 1,000 events (default)
python3 scripts/demo.py --events 10000 --report big.json     # larger run
```

## What the demo does

1. 32 events go through while the broker is up.
2. The broker stops. The gateway keeps accepting events over HTTP (HTTP 202 once the event is committed to SQLite): 968 more, which is exactly the pending limit the demo sets (`IOT_MAX_PENDING`). One more event gets HTTP 503 with `Retry-After`. Re-sending an ID with the same content returns 202; with different content it returns 409.
3. The gateway is killed with `SIGKILL` and restarted; the demo checks all 968 are still pending.
4. A broker comes back with receipt publishing blocked. The receiver commits some events, then is killed with `SIGKILL` and restarted.
5. The broker returns normally. The demo waits for the outbox to drain and compares every accepted ID and payload with what the receiver stored.

## Claims

| Claim | Value | Status |
| --- | --- | --- |
| Events lost out of 1,000 accepted | 0 | **Reproduced**, 6 of 6 runs (`missing_ids` 0, `unexpected_ids` 0, payloads identical) |
| Duplicate stored records | 0 | **Reproduced**, 6 of 6 runs. See the note on duplicates below |
| Events queued during the broker outage | 968 | **Reproduced**, 6 of 6 runs. It is the demo's own pending limit, not a measured capacity |
| Redeliveries seen by the receiver | 31 in the README run | **Reproduced as a range**: 11, 11, 17, 25, 31, 32 in six runs. It varies because it depends on when the receiver is killed |
| Recovery time (last broker restart to empty outbox) | 3.523 s in the README run | **Reproduced as a range**: 3.5, 3.6, 3.7, 3.9, 5.6, 5.6 s in six runs |
| Larger runs | 5,000 and 10,000 events: 0 missing, 0 duplicate stored records; recovery 13.9 s and 26.9 s (about 2.7 ms per event) | Measured here once each; not in the README |

Per-run values from this machine (1,000 events):

| Run | Redeliveries | Committed without receipt before the receiver was killed | Recovery (s) |
| ---: | ---: | ---: | ---: |
| 1 | 25 | 9 | 3.723 |
| 2 | 11 | 10 | 3.930 |
| 3 | 11 | 11 | 5.551 |
| 4 | 31 | 11 | 3.545 |
| 5 | 17 | 9 | 3.599 |
| 6 | 32 | 32 | 5.555 |

### "0 duplicates" means zero duplicate stored records

MQTT QoS 1 allows the same message to be delivered more than once, and the demo forces it by killing the receiver after it committed events but before the gateway saw the receipts. The receiver therefore **did** see redeliveries in every run (11 to 32). What it did not do is store any event twice: each ID is stored once and its `attempts` counter goes up. A statement of "0 duplicates" without "stored records" would be wrong.

## What the demo does not cover

- **Process crashes only.** `SIGKILL` of the gateway and of the receiver. Power loss, disk full and file system corruption are not tested. SQLite runs with `synchronous=FULL`, but the behaviour on real flash storage needs a test on the target device.
- **One broker, loopback, no TLS, a single device ID and a sequential sender.** No network partitions, no clock changes, no broker restart with a different persistent session.
- **Kill points are fixed** at the points listed above; they are not randomised.
- **One broker implementation** (Mosquitto 2.0.18).
- **Small sample.** Six runs at 1,000 events and one each at 5,000 and 10,000. All showed no loss, which supports the claim but is not proof.
- A debug build was used; throughput numbers are not a performance claim.

## Unit tests

`cargo test --locked` runs three tests: gateway store (capacity, receipts, idempotency across reopening), receiver store (single record, attempt counter, conflicting content rejected) and input validation.
