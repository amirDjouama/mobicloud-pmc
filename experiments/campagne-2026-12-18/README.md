# MobiCloud Android testbed: campaign of 18 December 2026

These are the measurements from Android phones forming one MobiCloud cluster (one super-peer and members, cluster size capped at 7).

- **Membership.** In the afternoon (before about 19:40) the membership changed: the super-peer counted between 4 and 8 active peers, and some identities left and others joined. At about 19:40 the phones were reinstalled. From then on the cluster was stable, with seven phones, including during the night series S2.
- **Fault scenarios superseded.** The fault scenarios in `faults/` could not show any repair and were run again on 20 December 2026. See `../campagne-2026-12-20/`, whose README explains why.

- Application and scripts: tag `banc-pmc-2026-12-18` of https://github.com/tareknaoui/MOBICLOUD.
- The night series (S2) used the same code plus commit `bdefd67`, which fixes the measurement of downloads.

Times in the CSV files are Unix epoch milliseconds. The campaign ran from about 16:55 to 00:15 local time (UTC+1).

## Devices

See `devices.csv`. Files are named after the phone's adb serial number.

## Layout

| Folder | Content |
|---|---|
| `transfers/` | Upload and download series. **S1**: afternoon, WiFi source realme RMX3840 and cellular source Xiaomi. **S2**: night, WiFi source realme RMX3740 and the same Xiaomi on cellular. Rows labelled `*-uplink-avant` and `*-uplink-apres` are raw-uplink probes, made outside MobiCloud before and after each series. |
| `parity/` | 1 MB uploads with k = 2 and a forced host availability of 0.99, 0.95, 0.90 and 0.80 (labels `parite_099` … `parite_080`). Column `n` is the parity m chosen by the policy. |
| `idle/` | Mean whole-phone current with the MobiCloud service running in the cluster (`idle_cluster`) and stopped (`idle_app_off`), screen on. |
| `gossip/` | Two 16-minute windows of protocol events recorded during WiFi transfers. Each window has one `events_<serial>.csv` per phone, `offsets.csv` (clock offset to the PC) and `window.csv`. |
| `faults/` | Fault injection: WiFi of the victims turned off. **Scenario A**: 3 victims, 90 s off and 240 s on, 3 cycles, run twice. **Scenario B**: 1 victim, 180 s off and 180 s on, 2 cycles. Each scenario has `injections.csv` (cut and restore times), `super_peers.csv` (super-peer before each cut), the events of each phone, and `offsets.csv`. |
| `phone_logs/` | Full protocol event logs pulled from five phones at the end of the campaign (`R5CY82XSS4B_events.1.csv` is the rotated part). |
| `analysis/` | Output of the analysis scripts on this folder. |
| `excluded/` | Rows and runs left out of the analysis, kept for transparency (see below). |

## Columns of the measurement files

These are the most useful columns.

- **Configuration:** `label`, `operation` (UPLOAD, DOWNLOAD, UPLINK, IDLE), `network_type`, `file_bytes`, and `k`, `n` (Reed–Solomon data and parity fragments).
- **Size:** `wire_bytes` (bytes sent, counting every host of every fragment) and `host_count`.
- **Times in ms:**
  - `select_ms`: peer selection for an upload, fragment lookup for a download.
  - `encrypt_ms` and `encode_ms`: upload processing.
  - `transfer_ms`: for an upload, from the end of encoding until the relay has accepted the last fragment. The relay forwards each fragment at once, or keeps it for 180 s if the host is offline; the host's own storage is not acknowledged. For a download, until the last valid fragment, fetched directly from members in the cluster table and through the relay otherwise.
  - `assemble_ms`: decoding and decryption.
  - `total_ms`: end-to-end time.
- **Throughput:** `goodput_mbps`.
- **Energy:** `energy_mj`, `energy_mj_per_mb`, `avg_current_ma`, `was_charging`, `battery_start_pct` and `battery_end_pct`.
- **Outcome:** `success` and `error`.

## Validity notes

- **Charging.** The cellular series (S1 `lte_*`, parity, S2) were run with the source on USB (`was_charging = true`). Their energy columns are not valid; times and throughput are.
- **realme RMX3740 (S2 WiFi source).** This phone reports a battery voltage that makes `energy_mj` and `energy_mj_per_mb` about 1000 times too small. `avg_current_ma` is valid.
- **50 MB cellular uploads (S1).** All ten failed with an out-of-memory error on the Xiaomi: the file is encrypted and encoded in memory.
- **10 MB cellular downloads (S2).** Six failed with "only 3/4 (or 2/4) valid blocks". These are genuine failures and are kept.
- **Idle member window.** The `idle_cluster` window of the member lasted 410 s instead of 120 s, because the measurement timer was suspended. The mean current is not affected.
- **Uploads with m = 1.** Each fragment is also stored on a second host, so `wire_bytes` is twice the fragment total.
- **Parity levels.** They were measured with the code of the tag, where the policy could choose m = 1. Since commit `cbdac64`, the policy never chooses fewer than two parity fragments when there are at least k + 2 hosts. The 0.99 level would now give m = 2 instead of 1; the other levels are unchanged.
- **Fault scenarios.** Superseded by the runs of 20 December (see the top of this file). These runs had three problems:
  - **No file to repair.** No file was uploaded after the reinstallation at 19:40, so the victims held nothing to repair.
  - **Cuts too short.** The cuts (90 s and 180 s) were shorter than the time the super-peer needs to detect a departure through the relay (217–247 s, measured on 20 December).
  - **WiFi only.** The script turned off WiFi only, so victims with mobile data may have stayed reachable over cellular.

## What was cleaned

The source files are unchanged; this folder is a reorganised copy.

1. **Duplicate phone files removed.** Some phones were connected to adb twice, by IP address and by wireless (mDNS) name, so they were logged twice. Duplicates were identified by identical event streams and removed. Each remaining file is named after the phone's serial number. `offsets.csv` and `super_peers.csv` were rewritten with the same names.
2. **Duplicate measurement files removed.**
   - `192_168_100_214_41019_measurements.csv` is a subset of the super-peer's other file.
   - `192_168_100_168_39719_measurements.csv` is a subset of the RMX3740 file.
3. **Instrumentation defect set aside.** In S1, 52 download rows were recorded as failures by an instrumentation defect: the download had completed, but the harness reported a failure. They were moved to `excluded/S1_downloads_instrumentation_defect.csv`. The defect is fixed in `bdefd67`, and all download figures come from S2.
4. **Aborted run set aside.** The first scenario A attempt (20261218-191955) was aborted by an adb problem and has no event files. It was moved to `excluded/`.
5. **Mixed series split.** The S1 cellular file was split into `transfers/` (labels `lte_*`) and `parity/` (labels `parite_*`). The RMX3740 file was split into `transfers/` and `idle/`.

## Reproducing the analysis

From the repository root:

```
python scripts/experiments/summarize.py experiments/campagne-2026-12-18/transfers/*.csv experiments/campagne-2026-12-18/parity/*.csv experiments/campagne-2026-12-18/idle/*.csv
python scripts/experiments/analyze-gossip.py experiments/campagne-2026-12-18/gossip/window2_20261218-181539
python scripts/experiments/analyze-faults.py experiments/campagne-2026-12-18/faults/scenarioA_run2_20261218-201845
```
