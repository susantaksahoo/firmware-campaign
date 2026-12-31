# Run report

Run: 1000 simulated devices (seed 42, default timings), `1.0.0 -> 2.0.0`, `maxConcurrent=300`,
`failureThresholdPercent=25`, `min_sample_size=200`. Wall-clock ~14 minutes. Produced with `scripts/run_campaign.py`.

## Final counts (campaign COMPLETED, nothing left in flight)

| State | Devices | Breakdown |
|---|---|---|
| SUCCEEDED | 848 | 777 by TransferComplete, 71 by version evidence only (`VERSION_CONFIRMED_NO_TRANSFER_COMPLETE`); 29 of these were later upgraded to TransferComplete confirmation, so final evidence is 806 TransferComplete / 42 version |
| FAILED | 104 | 45 `FAULT_9010`, 36 `REJECTED_UNSUPPORTED_IMAGE`, 23 `BOOT_ON_OLD_VERSION` |
| TIMED_OUT | 48 | all `NO_CALLBACK` (never answered a nudge) |

Failure rate (FAILED + TIMED_OUT) = 15.2%, below the 25% threshold, so the campaign did not halt.

## Comparison with simulator ground truth (`/_admin/summary`)

| Simulator profile | Count | Controller outcome |
|---|---|---|
| healthy | 815 | SUCCEEDED |
| no_tc (BOOT on new version, no TransferComplete) | 33 | SUCCEEDED via version evidence |
| 815 + 33 | 848 | 848 SUCCEEDED, matches devices on `2.0.0` in the simulator exactly |
| fault | 45 | FAILED `FAULT_9010` |
| reject | 36 | FAILED `REJECTED_UNSUPPORTED_IMAGE` |
| revert | 23 | FAILED `BOOT_ON_OLD_VERSION` |
| offline | 48 | TIMED_OUT `NO_CALLBACK` |

Every device was classified into the state that matches its profile, with no false success or false failure.
