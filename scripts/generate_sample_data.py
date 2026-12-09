"""Generate the sample data shipped in ``data/raw/``.

Everything is SYNTHETIC, generated with a fixed seed (42) so the output is
deterministic and the repo is self-contained. The shapes mimic the real
public schemas they are modelled on:

- MRF files: the CMS hospital price-transparency (MRF v3) shapes — tall CSV,
  wide CSV and JSON — one file per hospital per snapshot. Real MRFs vary
  hospital by hospital, so the sample deliberately mixes all three shapes.
- Encounters: Synthea-style synthetic patient encounters (no real patients).
- Hospital quality: CMS Provider Data-style hospital information and star
  ratings (fictional hospitals, plausible values).

Snapshots: 2026-10-01 (10 hospitals) and 2026-12-01 (11 hospitals — one
new hospital opens, two hospitals change star rating / beds, and ~30% of
prices move, so the SCD Type 2 history and the price-change mart have
something real to show).

A handful of deliberately bad rows are injected (invalid CPT, negative
price, negotiated > gross, missing prices, duplicate payer rows, bad
encounter dates, unknown hospital) so the data-quality checks and the
quarantine table are exercised on every run. They are listed in
``data/raw/README.md``.

Usage:  python scripts/generate_sample_data.py [--base-path PATH]
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

# ---------------------------------------------------------------- data model

HOSPITALS = [
    ("H001", "Riverside General Hospital", "Austin", "TX", 420),
    ("H002", "Lakeside Community Hospital", "Dallas", "TX", 310),
    ("H003", "Hillcrest Medical Center", "Houston", "TX", 580),
    ("H004", "Golden Gate General Hospital", "San Francisco", "CA", 640),
    ("H005", "Sunset Valley Hospital", "Los Angeles", "CA", 455),
    ("H006", "Bayview Memorial Hospital", "San Diego", "CA", 380),
    ("H007", "Empire State University Hospital", "New York", "NY", 720),
    ("H008", "Hudson River Community Hospital", "Albany", "NY", 265),
    ("H009", "Long Island Care Hospital", "Buffalo", "NY", 340),
    ("H010", "Cedar Creek Regional Hospital", "San Antonio", "TX", 295),
    ("H011", "Magnolia Springs Hospital", "Fort Worth", "TX", 210),  # opens Dec 2026
]

# (CPT code, description, base price USD)
PROCEDURES = [
    ("70553", "MRI brain with and without contrast", 2400),
    ("70551", "MRI brain without contrast", 1800),
    ("74177", "CT abdomen and pelvis with contrast", 1750),
    ("71046", "Chest X-ray, 2 views", 320),
    ("76700", "Ultrasound, abdominal, complete", 540),
    ("80053", "Comprehensive metabolic panel", 180),
    ("85025", "Complete blood count with differential", 95),
    ("93000", "Electrocardiogram, routine", 210),
    ("99213", "Office visit, established patient, level 3", 190),
    ("45378", "Colonoscopy, diagnostic", 2100),
    ("43239", "Upper GI endoscopy with biopsy", 1950),
    ("27447", "Total knee arthroplasty", 28500),
]

PAYERS = [
    "Aetna",
    "UnitedHealthcare",
    "Blue Cross Blue Shield",
    "Cigna",
    "Medicare",
    "Medicaid",
]
# payer -> typical negotiated multiplier on gross charge
PAYER_MULT = {
    "Aetna": (0.72, 0.95),
    "UnitedHealthcare": (0.70, 0.92),
    "Blue Cross Blue Shield": (0.75, 1.00),
    "Cigna": (0.68, 0.90),
    "Medicare": (0.45, 0.62),
    "Medicaid": (0.40, 0.55),
}
PLANS = ["Standard", "PPO", "HMO"]

SNAPSHOTS = ["2026-10-01", "2026-12-01"]
# tall CSV for H001-H005, wide CSV for H006-H008, JSON for H009-H011
FORMATS: dict[str, str] = {}
for _i in range(1, 6):
    FORMATS[f"H{_i:03d}"] = "tall"
for _i in range(6, 9):
    FORMATS[f"H{_i:03d}"] = "wide"
for _i in range(9, 12):
    FORMATS[f"H{_i:03d}"] = "json"


def _gross_and_cash(
    rng: random.Random, base: int, hosp_mult: float
) -> tuple[float, float]:
    """Gross charge and cash price for one (hospital, procedure).

    These are per-procedure, NOT per-payer: every payer's row for the same
    procedure shares the same gross/cash. (An earlier version computed them
    per payer row, which broke the wide-CSV pivot — each payer's row got a
    different gross and the pivot produced one row per payer instead of one
    per procedure.)
    """
    gross = round(base * hosp_mult * rng.uniform(1.35, 1.75), 2)
    cash = round(gross * rng.uniform(0.55, 0.75), 2)
    return gross, cash


def _negotiated(rng: random.Random, gross: float, payer: str) -> float:
    lo, hi = PAYER_MULT[payer]
    return round(gross * rng.uniform(lo, hi), 2)


def generate(base_path: Path) -> dict:
    rng = random.Random(42)
    raw = base_path / "data" / "raw"
    counts = {"mrf_rows": 0, "encounter_rows": 0, "bad_rows": 0}

    # Hospital multipliers and quality: fixed per hospital so snapshots agree.
    hosp_mult = {h[0]: rng.uniform(0.75, 2.1) for h in HOSPITALS}
    quality = {}
    for hid, name, city, state, beds in HOSPITALS:
        quality[hid] = {
            "hospital_id": hid,
            "hospital_name": name,
            "city": city,
            "state": state,
            "beds": beds,
            "star_rating": rng.randint(2, 5),
            "hcahps_stars": rng.randint(2, 5),
            "readmission_rate": round(rng.uniform(0.09, 0.19), 3),
        }
    # Snapshot 2 changes: two hospitals change rating/beds (SCD Type 2 demo).
    # The rating moves are guaranteed to differ from snapshot 1 — a plain
    # +1/-1 would be a no-op if the rating were already at the cap (5 or 1).
    quality_v2 = {hid: dict(row) for hid, row in quality.items()}
    h002_rating = quality["H002"]["star_rating"]
    quality_v2["H002"]["star_rating"] = h002_rating + 1 if h002_rating < 5 else 4
    quality_v2["H002"]["beds"] = quality["H002"]["beds"] + 24
    h007_rating = quality["H007"]["star_rating"]
    quality_v2["H007"]["star_rating"] = h007_rating - 1 if h007_rating > 1 else 2

    for snapshot in SNAPSHOTS:
        active = HOSPITALS if snapshot == "2026-12-01" else HOSPITALS[:10]
        q = quality_v2 if snapshot == "2026-12-01" else quality
        mrf_dir = raw / "mrf" / snapshot
        mrf_dir.mkdir(parents=True, exist_ok=True)

        for hid, name, city, state, beds in active:
            rows = []
            for code, desc, base in PROCEDURES:
                gross, cash = _gross_and_cash(rng, base, hosp_mult[hid])
                if snapshot == "2026-12-01" and rng.random() < 0.30:
                    # Gross charge moved between snapshots (price-change mart).
                    gross = round(gross * rng.uniform(0.95, 1.10), 2)
                for payer in PAYERS:
                    plan = rng.choice(PLANS)
                    negotiated = _negotiated(rng, gross, payer)
                    if snapshot == "2026-12-01" and rng.random() < 0.30:
                        # Negotiated rate moved between snapshots — capped
                        # below gross, so only the deliberately injected bad
                        # rows ever trip the negotiated_gt_gross DQ rule.
                        negotiated = min(
                            round(negotiated * rng.uniform(0.85, 1.25), 2),
                            round(gross * 0.99, 2),
                        )
                    rows.append(
                        {
                            "hospital_id": hid,
                            "hospital_name": name,
                            "code_type": "CPT",
                            "code": code,
                            "description": desc,
                            "payer": payer,
                            "plan": plan,
                            "gross_charge": gross,
                            "cash_price": cash,
                            "negotiated_rate": negotiated,
                            "setting": "outpatient",
                            "effective_date": snapshot,
                        }
                    )
            counts["mrf_rows"] += len(rows)
            fmt = FORMATS[hid]
            if fmt == "tall":
                path = mrf_dir / f"{hid}_mrf_tall.csv"
                with open(path, "w", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                    w.writeheader()
                    w.writerows(rows)
            elif fmt == "wide":
                path = mrf_dir / f"{hid}_mrf_wide.csv"
                pivoted: dict[tuple, dict] = {}
                for r in rows:
                    key = (
                        r["hospital_id"],
                        r["hospital_name"],
                        r["code_type"],
                        r["code"],
                        r["description"],
                        r["gross_charge"],
                        r["cash_price"],
                        r["setting"],
                        r["effective_date"],
                    )
                    pivoted.setdefault(key, {})[r["payer"]] = r["negotiated_rate"]
                with open(path, "w", newline="") as f:
                    fieldnames = [
                        "hospital_id",
                        "hospital_name",
                        "code_type",
                        "code",
                        "description",
                        "gross_charge",
                        "cash_price",
                        "setting",
                        "effective_date",
                    ] + PAYERS
                    w = csv.DictWriter(f, fieldnames=fieldnames)
                    w.writeheader()
                    for key, payers in pivoted.items():
                        row = dict(zip(fieldnames[:9], key))
                        row.update(payers)
                        w.writerow(row)
            else:  # json
                path = mrf_dir / f"{hid}_mrf.json"
                doc = {
                    "hospital_id": hid,
                    "hospital_name": name,
                    "standard_charges": [
                        {
                            k: v
                            for k, v in r.items()
                            if k not in ("hospital_id", "hospital_name")
                        }
                        for r in rows
                    ],
                }
                path.write_text(json.dumps(doc, indent=2))

        # Deliberately bad MRF rows (one tall file per snapshot) for DQ checks.
        bad_path = mrf_dir / "H001_mrf_bad_rows.csv"
        bad_rows = [
            {
                "hospital_id": "H001",
                "hospital_name": "Riverside General Hospital",
                "code_type": "CPT",
                "code": "ABC12",
                "description": "Invalid code row",
                "payer": "Aetna",
                "plan": "Standard",
                "gross_charge": 500,
                "cash_price": 300,
                "negotiated_rate": 400,
                "setting": "outpatient",
                "effective_date": snapshot,
            },
            {
                "hospital_id": "H001",
                "hospital_name": "Riverside General Hospital",
                "code_type": "CPT",
                "code": "70553",
                "description": "MRI brain with and without contrast",
                "payer": "Cigna",
                "plan": "Standard",
                "gross_charge": 2400,
                "cash_price": 1500,
                "negotiated_rate": -50,
                "setting": "outpatient",
                "effective_date": snapshot,
            },
            {
                "hospital_id": "H001",
                "hospital_name": "Riverside General Hospital",
                "code_type": "CPT",
                "code": "74177",
                "description": "CT abdomen and pelvis with contrast",
                "payer": "UHC",
                "plan": "PPO",
                "gross_charge": 1750,
                "cash_price": 1100,
                "negotiated_rate": 1900,
                "setting": "outpatient",
                "effective_date": snapshot,
            },
            {
                "hospital_id": "H001",
                "hospital_name": "Riverside General Hospital",
                "code_type": "CPT",
                "code": "85025",
                "description": "Complete blood count with differential",
                "payer": "Medicare",
                "plan": "Standard",
                "gross_charge": 95,
                "cash_price": "",
                "negotiated_rate": "",
                "setting": "outpatient",
                "effective_date": snapshot,
            },
        ]
        with open(bad_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(bad_rows[0].keys()))
            w.writeheader()
            w.writerows(bad_rows)
        counts["mrf_rows"] += len(bad_rows)
        counts["bad_rows"] += len(bad_rows)

        # Encounters: ~90 per hospital per snapshot.
        enc_dir = raw / "encounters" / snapshot
        enc_dir.mkdir(parents=True, exist_ok=True)
        enc_rows = []
        eid = 1
        for hid, name, city, state, beds in active:
            for _ in range(90):
                code, desc, base = rng.choice(PROCEDURES)
                payer = rng.choice(PAYERS)
                month = snapshot[5:7]
                day = rng.randint(1, 28)
                enc_rows.append(
                    {
                        "encounter_id": f"E{snapshot[:4]}{month}{eid:05d}",
                        "patient_id": f"P{rng.randint(1, 4000):05d}",
                        "hospital_id": hid,
                        "code": code,
                        "encounter_date": f"2026-{month}-{day:02d}",
                        "payer": payer,
                        "billed_amount": round(
                            base * hosp_mult[hid] * rng.uniform(1.2, 1.6), 2
                        ),
                        "discharge_status": rng.choice(
                            ["discharged", "discharged", "transferred"]
                        ),
                    }
                )
                eid += 1
        # Bad encounter rows.
        enc_rows.append(
            {
                "encounter_id": "E-BAD-001",
                "patient_id": "P00001",
                "hospital_id": "H001",
                "code": "70553",
                "encounter_date": "2026-13-40",
                "payer": "Aetna",
                "billed_amount": 2400,
                "discharge_status": "discharged",
            }
        )
        enc_rows.append(
            {
                "encounter_id": "E-BAD-002",
                "patient_id": "P00002",
                "hospital_id": "H999",
                "code": "70553",
                "encounter_date": "2026-10-05",
                "payer": "Aetna",
                "billed_amount": 2400,
                "discharge_status": "discharged",
            }
        )
        enc_rows.append(
            {
                "encounter_id": "E-BAD-003",
                "patient_id": "P00003",
                "hospital_id": "H002",
                "code": "70553",
                "encounter_date": "2026-10-06",
                "payer": "Aetna",
                "billed_amount": -100,
                "discharge_status": "discharged",
            }
        )
        with open(enc_dir / "encounters.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(enc_rows[0].keys()))
            w.writeheader()
            w.writerows(enc_rows)
        counts["encounter_rows"] += len(enc_rows)
        counts["bad_rows"] += 3

        # Hospital quality (CMS-style).
        q_dir = raw / "quality" / snapshot
        q_dir.mkdir(parents=True, exist_ok=True)
        with open(q_dir / "hospitals.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(next(iter(q.values())).keys()))
            w.writeheader()
            for hid, *_ in active:
                w.writerow(q[hid])
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Regenerate the synthetic sample data."
    )
    parser.add_argument("--base-path", default=None)
    args = parser.parse_args()
    base = (
        Path(args.base_path) if args.base_path else Path(__file__).resolve().parents[1]
    )
    counts = generate(base)
    print(f"generated sample data under {base / 'data' / 'raw'}: {counts}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
