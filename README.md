# MobiCloud - artefacts for the *Pervasive and Mobile Computing* revision

Cooperative storage on commodity Android smartphones: a cluster of
phones stores a user's files as encrypted erasure-coded fragments,
with no storage infrastructure beyond a stateless relay that holds
neither user data nor key material.

This repository is a mirror of the development repository, kept under
the corresponding author's account so that the artefact outlives the
project. It holds the application, the simulation code and the raw
measurements behind every quantity reported in the paper.

> **Paper** - *MobiCloud: Reliability-Aware Coordination and Adaptive
> Erasure Coding for Minimal-Infrastructure Smartphone Storage
> Clusters*, A. Djouama, Y. Nemiri, T. A. Naoui. Under revision at
> *Pervasive and Mobile Computing*.
>
> **Archive** - `doi:10.5281/zenodo.25466743`

---

## Where to look

| Path | What it contains |
| --- | --- |
| `app/` | the Android application |
| `scripts/experiments/` | the measurement scripts run during the hardware campaign |
| `experiments/campagne-2026-12-18/` | raw CSV output of the seven-device campaign of 18 December 2026 |
| `simulation/peersim-mobicloud/` | PeerSim code, configurations, results and analysis scripts |
| `simulation/peersim-mobicloud/paper_figures/` | the figures as they appear in the paper |
| `relay-server/` | the stateless relay |

Everything else in this repository is development material that the
mirror preserves but that the paper does not rely on.

## Code as measured

| Tag | Commit | What it is |
| --- | --- | --- |
| `banc-pmc-2026-12-18` | `cf56db3` | application and scripts of the hardware campaign |
| `banc-pmc-2026-12-07` | `411f094` | the build frozen when the campaign protocol was written |

The night series of the campaign additionally carries the
instrumentation fix of commit `bdefd67`, which corrected a measurement
harness that recorded successful downloads as failures. The fix
touched the measurement path only, not the application.

## Reading the provenance labels

Every quantity in the paper is labelled **measured**, **analytical**
or **simulated**, and each label corresponds to one place here.

- **Measured** - the hardware campaign of 18 December 2026:
  `experiments/` and `scripts/experiments/`.
- **Simulated** - the PeerSim campaigns and the election and placement
  models: `simulation/peersim-mobicloud/`, and the evaluation
  framework archived separately at `doi:10.5281/zenodo.22134319`.
- **Analytical** - closed forms re-derivable by hand, in the same
  evaluation framework.

Nothing in this repository should be reported as a hardware
measurement unless it comes from `experiments/`.

## What the campaign did not establish

Stated here as plainly as in the paper, because an artefact that only
shows the successes is not an artefact.

- The fault-injection scenarios disabled the Wi-Fi interface of their
  victims but not their mobile data, so the victims stayed reachable
  through the relay. The coordinator observed no departure and the
  repair path was never exercised on devices.
- A 50 MB upload failed in all ten attempts with an out-of-memory
  error: the implementation encrypts and codes the whole file in
  memory, so file size is bounded by the application heap.
- Cluster membership was not constant during the afternoon of the
  campaign. Two of the seven devices were not on the main Wi-Fi
  network and dropped out of the coordinator's view repeatedly. The
  afternoon gossip and idle-energy windows are reported in the paper
  as indicative rather than as measurements of a stable cluster.
- The parity rule was fed an instantaneous reliability score that can
  reach 1, which makes it select the minimum parity. The estimator has
  since been replaced; no result reported in the paper was produced by
  the replacement.

## Related

- `github.com/amirDjouama/mobiCloud` - the evaluation framework as
  submitted in August 2026, archived at
  `doi:10.5281/zenodo.22134319`. It predates this revision.

## Licence

Apache-2.0 - see `LICENSE`.
