#!/usr/bin/env python3
"""Trace, fragment par fragment, les réparations du super-peer pendant des campagnes de coupure.

Chaque réparation (REPAIR_REGENERATED, REPAIR_REGEN_FAILED, REPAIR_BUFFERED) est rattachée
à la dernière détection d'une victime qui la précède (PEER_INACTIVE), pas seulement au cycle
dans lequel elle tombe : un scan lancé à une coupure peut se prolonger au-delà du retour de la
victime, voire au-delà de la coupure suivante.

Pour chaque fragment régénéré, le script indique aussi qui avait créé le fichier (le super-peer
lui-même, ou un autre membre) et l'hôte qui a reçu le fragment régénéré.

    python scripts/experiments/trace-regenerations.py SORTIE.csv RUN1 [RUN2 ...]

Les RUN sont des dossiers produits par `mobicloud.sh faults` (injections.csv, super_peers.csv,
offsets.csv, events_<serie>.csv). Le journal du super-peer est fusionné sur tous les dossiers.
"""
import csv
import os
import re
import sys


def safe(serial):
    return re.sub(r"[^A-Za-z0-9]", "_", serial)


def read_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    out_path, runs = sys.argv[1], sys.argv[2:]

    cycles, events = [], {}
    for run in runs:
        name = os.path.basename(os.path.normpath(run))
        sp = read_csv(os.path.join(run, "super_peers.csv"))[0]["super_peers"].split()[0]
        offset = {r["serial"]: int(r["offset_ms"]) for r in read_csv(os.path.join(run, "offsets.csv"))}[sp]
        by_cycle = {}
        for r in read_csv(os.path.join(run, "injections.csv")):
            c = by_cycle.setdefault(int(r["cycle"]), {"run": name, "cycle": int(r["cycle"]), "victims": set()})
            t = int(r["host_epoch_ms"])
            c["victims"].add(r["serial"])
            key = "cut" if r["action"] == "cut" else "restore"
            c[key] = min(c.get(key, t), t) if key == "cut" else max(c.get(key, t), t)
        cycles += by_cycle.values()
        for suffix in ("__1.csv", ".csv"):
            path = os.path.join(run, f"events_{safe(sp)}{suffix}")
            if os.path.exists(path):
                for r in read_csv(path):
                    events[(r["timestamp_ms"], r["type"], r.get("detail", ""))] = int(r["timestamp_ms"]) - offset
    cycles.sort(key=lambda c: c["cut"])
    evts = sorted(((t, ty, d) for (_, ty, d), t in events.items()), key=lambda e: e[0])

    created = {}  # préfixe de bloc (16) -> [(t, nœud)]
    for t, ty, d in evts:
        if ty == "DHT_ENTRY_CREATED":
            block = re.search(r"block=([0-9a-f]+)", d)
            node = re.search(r"node=([0-9a-f]+)", d)
            if block and node:
                created.setdefault(block.group(1)[:16], []).append((t, node.group(1)[:8]))

    # Détections : premier PEER_INACTIVE après chaque coupure et avant le rétablissement + 60 s.
    detections = []
    for c in cycles:
        hits = [t for t, ty, _ in evts if ty == "PEER_INACTIVE" and c["cut"] <= t <= c["restore"] + 60_000]
        if hits:
            detections.append((hits[0], c))

    rows = []
    for t, ty, d in evts:
        if ty not in ("REPAIR_REGENERATED", "REPAIR_REGEN_FAILED", "REPAIR_BUFFERED"):
            continue
        before = [(td, c) for td, c in detections if td <= t]
        if not before:
            continue
        td, c = before[-1]
        block = d.split()[0].replace("regen:", "")[:16]
        history = created.get(block, [])
        origin = [h for h in history if h[0] < t - 1000]
        dest = [h for h in history if abs(h[0] - t) <= 2000] if ty == "REPAIR_REGENERATED" else []
        rows.append({
            "run": c["run"], "cycle": c["cycle"],
            "event": ty.replace("REPAIR_", ""), "block": block,
            "s_after_cut": round((t - c["cut"]) / 1000, 1),
            "s_after_detection": round((t - td) / 1000, 1),
            "host_back": "yes" if t > c["restore"] else "no",
            "file_created_by": "super-peer" if origin else "other member",
            "new_host": dest[0][1] if dest else "",
            "reason": " ".join(d.split()[1:]),
        })

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]) if rows else ["run"])
        w.writeheader()
        w.writerows(rows)

    for c in cycles:
        rs = [r for r in rows if r["run"] == c["run"] and r["cycle"] == c["cycle"]]
        regen = [r for r in rs if r["event"] == "REGENERATED"]
        det = next((round((td - c["cut"]) / 1000) for td, cc in detections if cc is c), None)
        print(f"{c['run']} cycle {c['cycle']}: détection {det} s après la coupure, retour à "
              f"{round((c['restore'] - c['cut']) / 1000)} s · régénérés {len(regen)} "
              f"(dont après le retour {sum(r['host_back'] == 'yes' for r in regen)}, "
              f"fichiers du super-peer {sum(r['file_created_by'] == 'super-peer' for r in regen)}) · "
              f"échecs {sum(r['event'] == 'REGEN_FAILED' for r in rs)} · "
              f"différés {sum(r['event'] == 'BUFFERED' for r in rs)}")
    print(f"Détail : {out_path}")


if __name__ == "__main__":
    main()
