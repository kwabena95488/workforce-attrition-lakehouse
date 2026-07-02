#!/usr/bin/env python3
"""Generate synthetic HR datasets using Faker.

Produces five CSV files in data/raw/ with realistic distributions
modeled after common HR analytics datasets (IBM HR Analytics, Huebner).
Uses a fixed random seed for full reproducibility.
"""

import csv
import os
import random
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from faker import Faker

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SEED = 42
OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

NUM_EMPLOYEES = 10_000
NUM_REVIEWS = 50_000
NUM_DEPARTMENTS = 50
NUM_COMP_CHANGES = 30_000
NUM_TERMINATIONS = 2_000

# Realistic HR distributions
LEVELS = ["IC1", "IC2", "IC3", "IC4", "Senior", "Staff", "Principal", "Manager", "Director", "VP"]
LEVEL_WEIGHTS = [0.15, 0.20, 0.20, 0.15, 0.10, 0.07, 0.03, 0.05, 0.03, 0.02]

DIVISIONS = ["Engineering", "Sales", "Marketing", "Finance", "HR", "Operations", "Legal", "Product"]

LOCATIONS = [
    "New York", "San Francisco", "Chicago", "Austin", "Seattle",
    "Boston", "Denver", "Atlanta", "Remote", "London",
]

REVIEW_PERIODS = ["2022-H1", "2022-H2", "2023-H1", "2023-H2", "2024-H1", "2024-H2"]
RATINGS = [1, 2, 3, 4, 5]
RATING_WEIGHTS = [0.03, 0.12, 0.35, 0.35, 0.15]

COMP_CHANGE_REASONS = [
    "Annual Merit", "Promotion", "Market Adjustment",
    "Equity Refresh", "Retention", "Role Change",
]
COMP_REASON_WEIGHTS = [0.40, 0.20, 0.15, 0.10, 0.08, 0.07]

TERM_REASONS = [
    "Resignation", "Better Opportunity", "Relocation",
    "Performance", "Layoff", "Retirement", "Personal",
]
TERM_REASON_WEIGHTS = [0.25, 0.20, 0.10, 0.12, 0.15, 0.08, 0.10]

COST_CENTER_PREFIXES = ["CC", "GL", "BU"]

fake = Faker()
Faker.seed(SEED)
random.seed(SEED)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _salary_for_level(level: str) -> int:
    """Return a realistic base salary for the given job level."""
    bands: dict[str, tuple[int, int]] = {
        "IC1": (55_000, 75_000),
        "IC2": (70_000, 95_000),
        "IC3": (85_000, 120_000),
        "IC4": (105_000, 145_000),
        "Senior": (130_000, 170_000),
        "Staff": (155_000, 200_000),
        "Principal": (185_000, 250_000),
        "Manager": (120_000, 175_000),
        "Director": (160_000, 230_000),
        "VP": (200_000, 320_000),
    }
    lo, hi = bands[level]
    return random.randint(lo // 1000, hi // 1000) * 1000


def _random_date(start: date, end: date) -> date:
    """Return a random date between start and end inclusive."""
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, max(delta, 0)))


def _write_csv(filepath: Path, headers: list[str], rows: list[list[Any]]) -> None:
    """Write rows to a CSV file with the given headers."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(rows)
    print(f"  Wrote {len(rows):>7,} rows -> {filepath}")


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def generate_departments() -> list[dict[str, Any]]:
    """Generate department records."""
    departments: list[dict[str, Any]] = []
    used_names: set[str] = set()

    for dept_id in range(1, NUM_DEPARTMENTS + 1):
        # Ensure unique department names
        while True:
            div = random.choice(DIVISIONS)
            suffix = fake.bs().split()[0].title()
            name = f"{div} - {suffix}"
            if name not in used_names:
                used_names.add(name)
                break

        prefix = random.choice(COST_CENTER_PREFIXES)
        departments.append({
            "dept_id": dept_id,
            "name": name,
            "cost_center": f"{prefix}-{dept_id:04d}",
            "division": div,
            "budget": random.randint(500, 5000) * 1000,
        })

    rows = [[d["dept_id"], d["name"], d["cost_center"], d["division"], d["budget"]] for d in departments]
    _write_csv(
        OUTPUT_DIR / "departments.csv",
        ["dept_id", "name", "cost_center", "division", "budget"],
        rows,
    )
    return departments


def generate_employees(departments: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Generate employee records with realistic distributions."""
    dept_ids = [d["dept_id"] for d in departments]
    employees: list[dict[str, Any]] = []
    manager_pool: list[int] = []

    for emp_id in range(1, NUM_EMPLOYEES + 1):
        level = random.choices(LEVELS, weights=LEVEL_WEIGHTS, k=1)[0]
        salary = _salary_for_level(level)
        hire_date = _random_date(date(2010, 1, 1), date(2024, 6, 30))
        dept = random.choice(dept_ids)
        location = random.choice(LOCATIONS)

        # Managers come from the existing pool once we have enough
        if level in ("Manager", "Director", "VP"):
            manager_pool.append(emp_id)

        manager_id = random.choice(manager_pool) if manager_pool and emp_id > 50 else ""

        employees.append({
            "employee_id": emp_id,
            "dept": dept,
            "hire_date": hire_date.isoformat(),
            "salary": salary,
            "level": level,
            "location": location,
            "manager_id": manager_id,
        })

    rows = [
        [e["employee_id"], e["dept"], e["hire_date"], e["salary"], e["level"], e["location"], e["manager_id"]]
        for e in employees
    ]
    _write_csv(
        OUTPUT_DIR / "employees.csv",
        ["employee_id", "dept", "hire_date", "salary", "level", "location", "manager_id"],
        rows,
    )
    return employees


def generate_performance_reviews(employees: list[dict[str, Any]]) -> None:
    """Generate performance review records across multiple periods."""
    emp_ids = [e["employee_id"] for e in employees]
    rows: list[list[Any]] = []

    for review_id in range(1, NUM_REVIEWS + 1):
        emp_id = random.choice(emp_ids)
        period = random.choice(REVIEW_PERIODS)
        rating = random.choices(RATINGS, weights=RATING_WEIGHTS, k=1)[0]
        goals_met = max(0.0, min(1.0, round(random.gauss(0.7, 0.15), 2)))
        reviewer_id = random.choice(emp_ids)

        # Avoid self-reviews
        while reviewer_id == emp_id:
            reviewer_id = random.choice(emp_ids)

        rows.append([review_id, emp_id, period, rating, goals_met, reviewer_id])

    _write_csv(
        OUTPUT_DIR / "performance_reviews.csv",
        ["review_id", "employee_id", "period", "rating", "goals_met", "reviewer_id"],
        rows,
    )


def generate_compensation_changes(employees: list[dict[str, Any]]) -> None:
    """Generate compensation change records."""
    rows: list[list[Any]] = []

    for change_id in range(1, NUM_COMP_CHANGES + 1):
        emp = random.choice(employees)
        emp_id = emp["employee_id"]
        hire_date = date.fromisoformat(emp["hire_date"])
        effective_date = _random_date(
            max(hire_date, date(2015, 1, 1)),
            date(2024, 12, 31),
        )
        reason = random.choices(COMP_CHANGE_REASONS, weights=COMP_REASON_WEIGHTS, k=1)[0]

        old_salary = emp["salary"] + random.randint(-10, 10) * 1000
        old_salary = max(old_salary, 40_000)

        if reason == "Promotion":
            pct = random.uniform(0.08, 0.20)
        elif reason == "Market Adjustment":
            pct = random.uniform(0.05, 0.15)
        elif reason == "Retention":
            pct = random.uniform(0.05, 0.12)
        else:
            pct = random.uniform(0.02, 0.06)

        new_salary = int(old_salary * (1 + pct))
        rows.append([change_id, emp_id, effective_date.isoformat(), old_salary, new_salary, reason])

    _write_csv(
        OUTPUT_DIR / "compensation_changes.csv",
        ["change_id", "employee_id", "effective_date", "old_salary", "new_salary", "reason"],
        rows,
    )


def generate_terminations(employees: list[dict[str, Any]]) -> None:
    """Generate termination records for a subset of employees."""
    # Sample employees who may have been terminated
    terminated = random.sample(employees, min(NUM_TERMINATIONS, len(employees)))
    rows: list[list[Any]] = []

    for term_id, emp in enumerate(terminated, start=1):
        hire_date = date.fromisoformat(emp["hire_date"])
        term_date = _random_date(
            hire_date + timedelta(days=90),
            date(2024, 12, 31),
        )
        reason = random.choices(TERM_REASONS, weights=TERM_REASON_WEIGHTS, k=1)[0]
        voluntary = reason in ("Resignation", "Better Opportunity", "Relocation", "Retirement", "Personal")

        rows.append([term_id, emp["employee_id"], term_date.isoformat(), reason, voluntary])

    _write_csv(
        OUTPUT_DIR / "terminations.csv",
        ["term_id", "employee_id", "term_date", "reason", "voluntary"],
        rows,
    )


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    """Generate all synthetic HR datasets."""
    print("Generating synthetic HR datasets...")
    print(f"  Output directory: {OUTPUT_DIR}")
    print(f"  Random seed: {SEED}\n")

    departments = generate_departments()
    employees = generate_employees(departments)
    generate_performance_reviews(employees)
    generate_compensation_changes(employees)
    generate_terminations(employees)

    print("\nDone. All datasets written to data/raw/")


if __name__ == "__main__":
    main()
