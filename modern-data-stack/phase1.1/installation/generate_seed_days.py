"""Generate the day-2 and day-3 exports of mySuperSaaS from the day-1 seed.

Deterministic (fixed random seed): running it twice gives the same files.
Usage, from this folder:  python generate_seed_days.py

What changes between days (so that the Data Warehouse lab has something to show):
  day 2 (2025-01-02)  3 role changes, 1 user moves to another tenant, 2 new users,
                      1 new tenant, 1 tenant upgrades its plan (SCD1 overwrite)
  day 3 (2025-01-03)  2 role changes (one user changes for the 2nd time), 1 new user
Dirty rows added on purpose in each incremental file:
  1 negative duration, 1 empty duration, 1 duplicated usage_id,
  1 unknown feature (f999), 1 late-arriving event dated the day before.
"""
import csv
import datetime as dt
import random
import uuid
from pathlib import Path

ROOT = Path(__file__).parent / "seed" / "saas-export" / "incoming"
DAY1 = ROOT / "batch_date=2025-01-01"
NS = uuid.UUID("6f1d2c3a-0000-4000-8000-000000000001")
EVENTS_PER_DAY = 800


def read(path):
    with open(path, newline="") as f:
        r = csv.DictReader(f)
        return r.fieldnames, list(r)


def write(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def uid(label):
    return str(uuid.uuid5(NS, label))


def main():
    rnd = random.Random(42)
    t_fields, tenants = read(DAY1 / "full" / "tenants.csv")
    u_fields, users = read(DAY1 / "full" / "users.csv")
    f_fields, features = read(DAY1 / "full" / "features.csv")
    e_fields, _ = read(DAY1 / "incremental" / "feature_usage.csv")

    known_tenants = {t["tenant_id"] for t in tenants}
    feature_ids = [f["feature_id"] for f in features if f["feature_id"] != "f999"]

    def clean_users():
        """Users seen once, with a role and a known tenant: safe targets for changes."""
        seen = {}
        for u in users:
            seen.setdefault(u["user_id"], []).append(u)
        return sorted(
            (v[0] for v in seen.values() if len(v) == 1 and v[0]["role"] and v[0]["tenant_id"] in known_tenants),
            key=lambda u: u["user_id"],
        )

    def set_user(user_id, **changes):
        for u in users:
            if u["user_id"] == user_id:
                u.update(changes)

    def events(day, n, must_include):
        ts0 = dt.datetime.combine(day, dt.time(0, 0, 0))
        candidates = [u for u in users if u["tenant_id"] in known_tenants]
        # about two thirds of the users are active on a given day (keeps DAU realistic),
        # and the users who changed that day are always active so the change shows in the facts
        active = rnd.sample(candidates, int(len(candidates) * 0.65))
        active += [u for u in candidates if u["user_id"] in must_include and u not in active]
        rows = []
        for i in range(n):
            u = rnd.choice(active)
            rows.append({
                "usage_id": uid(f"{day}-event-{i}"),
                "tenant_id": u["tenant_id"],
                "user_id": u["user_id"],
                "feature_id": rnd.choice(feature_ids),
                "used_at": (ts0 + dt.timedelta(seconds=rnd.randrange(86400))).strftime("%Y-%m-%d %H:%M:%S"),
                "duration_sec": rnd.randrange(5, 900),
            })
        # dirty rows, on purpose
        rows[10]["duration_sec"] = -42                      # NEGATIVE_DURATION
        rows[20]["duration_sec"] = ""                       # empty duration
        rows.append(dict(rows[30]))                         # DUPLICATE_USAGE_ID
        rows[40]["feature_id"] = "f999"                     # unknown feature
        late = dict(rows[50], usage_id=uid(f"{day}-late"))  # late-arriving event
        late["used_at"] = (ts0 - dt.timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")
        rows.append(late)
        return rows

    def export(day, must_include):
        out = ROOT / f"batch_date={day}"
        write(out / "full" / "tenants.csv", t_fields, tenants)
        write(out / "full" / "users.csv", u_fields, users)
        write(out / "full" / "features.csv", f_fields, features)
        write(out / "incremental" / "feature_usage.csv", e_fields, events(day, EVENTS_PER_DAY, must_include))

    # ---------------- day 2 ----------------
    day = dt.date(2025, 1, 2)
    pool = clean_users()
    changed = rnd.sample(pool, 4)
    for u in changed[:3]:
        set_user(u["user_id"], role="admin" if u["role"] != "admin" else "editor")
    mover = changed[3]
    other = sorted(known_tenants - {mover["tenant_id"]})[0]
    set_user(mover["user_id"], tenant_id=other)

    new_tenant = {"tenant_id": uid("tenant-13"), "name": "Tenant_13", "plan": "pro",
                  "region": "eu-west-1", "created_at": "2025-01-02 08:00:00"}
    tenants.append(new_tenant)
    known_tenants.add(new_tenant["tenant_id"])
    for t in tenants:  # one plan upgrade: SCD1 = overwrite, no history kept
        if t["name"] == "Tenant_03":
            t["plan"] = "enterprise"
    users.append({"user_id": uid("user-day2-a"), "tenant_id": new_tenant["tenant_id"], "email": "user1@tenant_13.com",
                  "role": "admin", "created_at": "2025-01-02 08:05:00", "last_login_at": "2025-01-02 08:10:00"})
    users.append({"user_id": uid("user-day2-b"), "tenant_id": tenants[0]["tenant_id"], "email": "new.hire@tenant_01.com",
                  "role": "viewer", "created_at": "2025-01-02 09:00:00", "last_login_at": "2025-01-02 09:30:00"})
    export(day, {c["user_id"] for c in changed} | {uid("user-day2-a"), uid("user-day2-b")})

    # ---------------- day 3 ----------------
    day = dt.date(2025, 1, 3)
    again = changed[0]  # second change for the same user => 3 versions in dim_user
    set_user(again["user_id"], role="viewer")
    other_user = [u for u in clean_users() if u["user_id"] not in {c["user_id"] for c in changed}][0]
    set_user(other_user["user_id"], role="admin" if other_user["role"] != "admin" else "editor")
    users.append({"user_id": uid("user-day3-a"), "tenant_id": new_tenant["tenant_id"], "email": "user2@tenant_13.com",
                  "role": "editor", "created_at": "2025-01-03 10:00:00", "last_login_at": "2025-01-03 10:15:00"})
    export(day, {again["user_id"], other_user["user_id"], uid("user-day3-a")})
    print("Generated:", *sorted(p.name for p in ROOT.iterdir()))


if __name__ == "__main__":
    main()
