# MobiCloud Android testbed: fault injection of 20 December 2026

These are the measurements of the fault-injection scenarios, run again on 20 December 2026 because the runs of 18 December could not show any repair (see "Why the runs were repeated").

Seven Android phones formed one MobiCloud cluster, capped at 7 (one super-peer and six members). Four phones were at site 1 on USB, so that their network could be cut by adb. Three phones were at site 2 and reached the cluster through the relay (`mobicloud.onrender.com`).

Times in the CSV files are Unix epoch milliseconds. The runs took place from about 20:55 to 23:46 local time (UTC+1).

## Code

| Runs | Application | Built from commit |
|---|---|---|
| Scenario B, `scenarioA_before_fix`, trial | `MobiCloud-7nodes-2026-12-19-m2.apk` | `cbdac64` (parity m ≥ 2) |
| Scenario A | `MobiCloud-7nodes-2026-12-20-cb.apk` | `365cde9` (circuit-breaker fix, see below) |

All runs used `scripts/experiments/mobicloud.sh` as of commit `1000e0d`. That version cuts WiFi **and** mobile data of each victim, and checks 8 s after each cut that the victim no longer reaches the Internet. The results of that check are in `net_checks.csv`: no victim was online after any cut.

## Devices

See `devices.csv`. Files are named after the adb serial number. Phones get a new node identifier when the application is reinstalled. The table therefore gives one identifier for the build used in scenario B (also valid for `scenarioA_before_fix`) and one for scenario A.

## Protocol

Before each run, the super-peer uploaded three 1 MB files with k = 4. The parity policy chose m = 2, so each file was stored as RS(4,2) on the six other phones, one fragment per phone. Every victim therefore held exactly one fragment of each file. These uploads are in `uploads/`.

| Scenario | Victims | Off / on | Cycles | Commands |
|---|---|---|---|---|
| B | 1 (`5b2be201`) | 420 s / 120 s | 3 runs of 1 cycle, new files before each | `run R5CY82XSS4B prepB 1 3 upload-only charging`, then `faults 420 120 1 5b2be201` |
| A | 3 (`5b2be201`, `5d82270c`, `10ADBG1K6X000QD`) | 300 s / 240 s | 3 | `run R5CY82XSS4B prepA 1 3 upload-only charging`, then `faults 300 240 3 …` |

All seven phones were reinstalled before scenario A, so the run started without any earlier file or fragment.

## Layout

| Folder | Content |
|---|---|
| `faults/scenarioB_rep1…rep3_*` | The three runs of scenario B. |
| `faults/scenarioA_*` | Scenario A with the fixed circuit breaker. |
| `faults/scenarioA_before_fix_*` | The first run of scenario A (330 s off, 3 cycles), with the earlier build. Its circuit breaker never opened. The run is kept because it shows the defect. |
| `uploads/` | The 15 preparation uploads (all succeeded) and the raw-uplink probes around them. |
| `analysis/` | Output of `analyze-faults.py` (`faults.txt`, `fault_summary_*.csv`) and of `trace-regenerations.py` (`regenerations*.csv`, `regenerations.txt`). |
| `excluded/trial_2min_*` | A 120 s trial cut. It was too short to be detected (see below) and is kept only for transparency. |

Each run folder has `injections.csv` (cut and restore times on the PC clock), `super_peers.csv` (super-peer before each cut: always `R5CY82XSS4B`), `net_checks.csv`, `offsets.csv` (phone clock minus PC clock), and the protocol events of the four USB phones. The events of the three remote phones were not collected. The super-peer's event file is cumulative: each scenario B folder holds the whole log since 21:13.

## Results in brief

- **Detection.** The super-peer declared a victim inactive 217–247 s after the cut. The inactivity threshold is 60 s, but the relay keeps a disconnected phone in its peer list for 180 s, and the super-peer refreshes its table from that list.
- **Scenario B.** Every run regenerated the victim's fragments of the three files without the file key. Run 1 regenerated 3 fragments, 21–59 s after detection, all before the victim came back. Run 2 regenerated 14: the 3 fragments of the super-peer's files, plus 11 fragments of files uploaded from site 2 just before. Run 3 regenerated 3. The super-peer regenerates one fragment at a time, about every 25 s (median gap). In run 2, 10 of the 14 regenerations therefore came after the victim had returned. The scan works on the peer list taken at its start, so it does not notice the return; those regenerations add a redundant copy but lose nothing. One fragment of another file from site 2 (`a92f0249…`) could not be regenerated ("0/4 fragments reachable") in runs 2 and 3.
- **Scenario A.** In each cycle the circuit breaker opened as soon as all three victims had been detected, at a churn of 3/7 = 43 %. It deferred the regeneration of the 9 fragments held by the victims (`REPAIR_BUFFERED`). It closed 120 s later, 50–66 s after the victims came back, with all 7 peers active. No fragment was regenerated. In each cycle one attempt had started on the first detection, before the circuit opened, and failed: only 3 of the 4 fragments it needed were reachable.
- **Scenario A before the fix.** The circuit breaker never opened. It divided the departures by every row of the super-peer's peer table, including at least five identities left inactive since earlier reinstallations, so the rate stayed at or below 3/11 = 27 %, under the 30 % threshold. The super-peer tried 36 regenerations: 11 succeeded and 25 failed. Commit `365cde9` counts only the active peers and those that left within the churn window.

## Validity notes

- **Charging.** All USB phones were charging, so the energy columns of `uploads/` are not valid.
- **Upload time.** An upload is reported complete when the relay has accepted every fragment. The relay forwards a fragment at once, or keeps it for 180 s if the host is offline; the host's own storage is not acknowledged.
- **Circuit openings before the first cut.** `analyze-faults.py` reports one "false alarm" per run. In scenario B, the opening at 21:14 followed the restart of the cluster at about 21:00 (see below). In scenario A, the opening at 23:13 came from the identities left by the reinstallation. Both closed before the first cut.
- **Display.** During the runs, the super-peer showed 7/7 while some members showed 6/7. This is a known lag of the members' display and did not affect the protocol.

## What happened during the evening

- **20:57.** A 120 s trial cut was not detected, because detection takes about 4 min (`excluded/`).
- **21:00.** Just after the trial, the cluster broke up and re-formed. The most likely cause is the rotation of the super-peer mandate (30 min), which the script re-enables at the end of a run. The Samsung was super-peer again by 21:23. From then on, `mobicloud.sh rotation off` was run after every `faults` command.
- **21:30–22:10.** Scenario B, three runs. A remote member uploaded a few files from site 2 between runs 1 and 2.
- **22:12–22:42.** Scenario A with the earlier build. The circuit breaker did not open; the defect was found and fixed (`365cde9`).
- **23:10–23:46.** The seven phones were reinstalled with the fixed build, then scenario A was run.

## Why the runs were repeated

The scenarios of 18 December (`../campagne-2026-12-18/faults/`) are superseded, for three reasons:

1. **No file to repair.** The phones had been reinstalled at 19:40, just before those runs, and no file was uploaded afterwards.
2. **Cuts too short.** The 90 s and 180 s cuts were shorter than the time the super-peer needs to detect a departure through the relay.
3. **WiFi only.** Only WiFi was cut, so victims with mobile data may have stayed online.

## Reproducing the analysis

From the repository root:

```
python scripts/experiments/analyze-faults.py experiments/campagne-2026-12-20/faults/scenarioA_20261220-231839
python scripts/experiments/trace-regenerations.py out_B.csv experiments/campagne-2026-12-20/faults/scenarioB_rep1_20261220-213006 experiments/campagne-2026-12-20/faults/scenarioB_rep2_20261220-215114 experiments/campagne-2026-12-20/faults/scenarioB_rep3_20261220-220105
```

`analyze-faults.py` writes a `fault_summary.csv` into the run folder; the copies in `analysis/` were moved there.
