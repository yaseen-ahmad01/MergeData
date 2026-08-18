"""
etl_pipeline.py
================
Ingests source1_naukri_applicants.csv, source2_gig_workers.csv and
source3_cbnexus_contacts.csv into a single MySQL database, resolving the
"same person, no shared ID" problem via deterministic multi-key matching
(normalized email + normalized phone) using a union-find (disjoint set).

USAGE
-----
    # Demo / local test (no MySQL server needed, uses SQLite):
    python3 etl_pipeline.py --engine sqlite --db people.db \
        --src1 source1_naukri_applicants.csv \
        --src2 source2_gig_workers.csv \
        --src3 source3_cbnexus_contacts.csv

    # Real run against MySQL:
    python3 etl_pipeline.py --engine mysql \
        --host localhost --user root --password secret --database people_db \
        --src1 source1_naukri_applicants.csv \
        --src2 source2_gig_workers.csv \
        --src3 source3_cbnexus_contacts.csv

Both modes run the exact same extraction / cleaning / matching logic;
only the DDL dialect and the connector differ.
"""

import argparse
import csv
import re
import sys
from collections import defaultdict
from datetime import datetime

# --------------------------------------------------------------------------
# 1. NORMALIZATION HELPERS  (the "T" in ETL — also doubles as the matching key
#    generator, since a match is only as good as the normalization behind it)
# --------------------------------------------------------------------------

CITY_ALIASES = {
    "gurgaon": "Gurugram", "gurugram": "Gurugram",
    "bangalore": "Bengaluru", "bengaluru": "Bengaluru",
    "delhi": "Delhi", "new delhi": "Delhi", "delhi ncr": "Delhi",
    "noida": "Noida", "pune": "Pune",
}

def norm_phone(raw):
    """Strip everything but digits, then keep the last 10 (Indian mobile
    numbers are 10 digits; +91 / leading 0 / dashes are just formatting)."""
    if not raw:
        return None
    digits = re.sub(r"\D", "", str(raw))
    if len(digits) >= 10:
        return digits[-10:]
    return None

def norm_email(raw):
    if not raw:
        return None
    e = raw.strip().lower()
    return e if re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", e) else None

def norm_name(raw):
    if not raw:
        return None
    return re.sub(r"\s+", " ", raw.strip()).title()

def norm_city(raw):
    if not raw:
        return None
    key = re.sub(r"\s+", " ", raw.strip()).lower()
    return CITY_ALIASES.get(key, key.title())

def norm_status(raw):
    if not raw:
        return "unknown"
    return raw.strip().lower()

def norm_verified(raw):
    if not raw:
        return None
    v = raw.strip().lower()
    return v in ("y", "yes", "true", "1")

def parse_rate(raw):
    """'1415/hr' -> (1415.0,'hour'); '73k/month' -> (73000.0,'month')."""
    if not raw:
        return None, None
    m = re.match(r"([\d.]+)\s*(k)?\s*/\s*(hr|hour|month)", raw.strip(), re.I)
    if not m:
        return None, None
    amount = float(m.group(1))
    if m.group(2):
        amount *= 1000
    unit = "hour" if m.group(3).lower().startswith("h") else "month"
    return amount, unit

def parse_date(raw):
    """Applied Date arrives in at least 4 different formats - normalize to
    ISO 8601 (YYYY-MM-DD) for storage, or None if unparsable."""
    if not raw:
        return None
    raw = raw.strip()
    fmts = ["%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%m/%d/%Y", "%d %b %Y", "%d %B %Y"]
    for f in fmts:
        try:
            return datetime.strptime(raw, f).date().isoformat()
        except ValueError:
            continue
    return None

def split_skills(raw):
    if not raw:
        return []
    return sorted({s.strip().lower() for s in raw.split(",") if s.strip()})

# --------------------------------------------------------------------------
# 2. EXTRACT — read each CSV, quarantine structurally broken rows
# --------------------------------------------------------------------------

def read_source1(path, rejects):
    rows = []
    with open(path, encoding="utf-8") as f:
        for i, r in enumerate(csv.DictReader(f), start=2):
            name, email, phone = r.get("Full Name"), r.get("Email"), r.get("Phone")
            if not name or not (norm_email(email) or norm_phone(str(phone))):
                rejects.append(("source1", i, r, "missing name or any identifying key"))
                continue
            rows.append({
                "row_ref": i,
                "full_name": norm_name(name),
                "raw_name": name,
                "email": norm_email(email),
                "phone": norm_phone(str(phone)),
                "city": norm_city(r.get("City")),
                "experience_years": float(r["Experience (Years)"]) if r.get("Experience (Years)") else None,
                "current_ctc": float(r["Current CTC"]) if r.get("Current CTC") else None,
                "applied_date": parse_date(r.get("Applied Date")),
                "skills": split_skills(r.get("Skills")),
            })
    return rows

def read_source2(path, rejects):
    rows = []
    with open(path, encoding="utf-8") as f:
        for i, r in enumerate(csv.DictReader(f), start=2):
            email = norm_email(r.get("email_id"))
            name = r.get("worker_name")
            # structural sanity checks: blank rows, column-shifted rows
            # (e.g. a rate string like "react, javascript, mysql" sitting in
            # the email_id column) both fail the email-format regex, so a
            # missing normalized email is our quarantine trigger here.
            if not email or not name or not re.match(r"^[A-Za-z .]+$", name):
                rejects.append(("source2", i, r, "blank row / column-shifted row / invalid email"))
                continue
            amount, unit = parse_rate(r.get("rate"))
            rows.append({
                "row_ref": i,
                "full_name": norm_name(name),
                "raw_name": name,
                "email": email,
                "phone": None,
                "city": norm_city(r.get("location")),
                "status": norm_status(r.get("status")),
                "rate_amount": amount,
                "rate_unit": unit,
                "skills": split_skills(r.get("skill_tags")),
            })
    return rows

def read_source3(path, rejects):
    rows = []
    with open(path, encoding="utf-8") as f:
        for i, r in enumerate(csv.DictReader(f), start=2):
            name, phone = r.get("Name"), r.get("Phone Number")
            if name == "Name" or phone == "Phone Number":
                rejects.append(("source3", i, r, "duplicated header row embedded as data"))
                continue
            phone_n = norm_phone(phone)
            if not name or not phone_n:
                rejects.append(("source3", i, r, "missing name or unparsable phone"))
                continue
            rows.append({
                "row_ref": i,
                "full_name": norm_name(name),
                "raw_name": name,
                "email": None,
                "phone": phone_n,
                "city": norm_city(r.get("City")),
                "verified": norm_verified(r.get("Verified")),
                "projects_completed": int(r["Projects Completed"]) if r.get("Projects Completed") else None,
            })
    return rows

# --------------------------------------------------------------------------
# 3. MATCH — union-find over normalized email / phone
#    (identity resolution: rows are nodes, a shared normalized email or
#    normalized phone is an edge; connected components = one real person)
# --------------------------------------------------------------------------

class UnionFind:
    def __init__(self):
        self.parent = {}

    def find(self, x):
        self.parent.setdefault(x, x)
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[ra] = rb

def build_master_people(s1, s2, s3):
    uf = UnionFind()
    node_rows = {}  # node_id -> row dict (with source tag)
    email_index = defaultdict(list)
    phone_index = defaultdict(list)

    def register(source, rows):
        for r in rows:
            node = (source, r["row_ref"])
            node_rows[node] = {**r, "source": source}
            if r.get("email"):
                email_index[r["email"]].append(node)
            if r.get("phone"):
                phone_index[r["phone"]].append(node)
            uf.find(node)  # ensure it exists even if isolated

    register("source1", s1)
    register("source2", s2)
    register("source3", s3)

    for key, nodes in list(email_index.items()) + list(phone_index.items()):
        for n in nodes[1:]:
            uf.union(nodes[0], n)

    groups = defaultdict(list)
    for node in node_rows:
        groups[uf.find(node)].append(node)

    people = []
    for root, nodes in groups.items():
        member_rows = [node_rows[n] for n in nodes]
        # canonical name: prefer the version seen in source1 (most complete
        # source), else source3, else source2
        canon = next((m for m in member_rows if m["source"] == "source1"),
                 next((m for m in member_rows if m["source"] == "source3"),
                      member_rows[0]))
        people.append({
            "canonical_name": canon["full_name"],
            "canonical_email": next((m["email"] for m in member_rows if m.get("email")), None),
            "canonical_phone": next((m["phone"] for m in member_rows if m.get("phone")), None),
            "canonical_city": canon.get("city"),
            "sources": sorted({m["source"] for m in member_rows}),
            "members": member_rows,
        })
    return people

# --------------------------------------------------------------------------
# 4. LOAD — write into the relational schema (MySQL or SQLite)
# --------------------------------------------------------------------------

DDL_STATEMENTS = []  # populated per-engine at runtime, see get_ddl()

def get_ddl(engine):
    autoinc = "INT AUTO_INCREMENT PRIMARY KEY" if engine == "mysql" else "INTEGER PRIMARY KEY AUTOINCREMENT"
    engine_clause = "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4" if engine == "mysql" else ""
    return f"""
    CREATE TABLE people (
        person_id {autoinc},
        name VARCHAR(150) NOT NULL,
        email VARCHAR(150),
        phone VARCHAR(15),
        city VARCHAR(80),
        matched_sources VARCHAR(60) NOT NULL,
        created_at {"TIMESTAMP DEFAULT CURRENT_TIMESTAMP" if engine=="mysql" else "TIMESTAMP DEFAULT CURRENT_TIMESTAMP"}
    ) {engine_clause};

    CREATE TABLE naukri_applications (
        application_id {autoinc},
        person_id INT NOT NULL,
        source_row_ref INT,
        raw_full_name VARCHAR(150),
        email VARCHAR(150),
        phone VARCHAR(15),
        city VARCHAR(80),
        experience_years DECIMAL(4,1),
        current_ctc DECIMAL(12,2),
        applied_date DATE,
        FOREIGN KEY (person_id) REFERENCES people(person_id)
    ) {engine_clause};

    CREATE TABLE gig_worker_profiles (
        profile_id {autoinc},
        person_id INT NOT NULL,
        source_row_ref INT,
        raw_full_name VARCHAR(150),
        email VARCHAR(150),
        city VARCHAR(80),
        status VARCHAR(20),
        rate_amount DECIMAL(10,2),
        rate_unit VARCHAR(10),
        FOREIGN KEY (person_id) REFERENCES people(person_id)
    ) {engine_clause};

    CREATE TABLE cbnexus_contacts (
        contact_id {autoinc},
        person_id INT NOT NULL,
        source_row_ref INT,
        raw_full_name VARCHAR(150),
        phone VARCHAR(15),
        city VARCHAR(80),
        verified BOOLEAN,
        projects_completed INT,
        FOREIGN KEY (person_id) REFERENCES people(person_id)
    ) {engine_clause};

    CREATE TABLE skills (
        skill_id {autoinc},
        skill_name VARCHAR(60) UNIQUE NOT NULL
    ) {engine_clause};

    CREATE TABLE person_skills (
        person_id INT NOT NULL,
        skill_id INT NOT NULL,
        source VARCHAR(20) NOT NULL,
        PRIMARY KEY (person_id, skill_id, source),
        FOREIGN KEY (person_id) REFERENCES people(person_id),
        FOREIGN KEY (skill_id) REFERENCES skills(skill_id)
    ) {engine_clause};

    CREATE TABLE rejected_rows (
        reject_id {autoinc},
        source_file VARCHAR(30),
        source_row_ref INT,
        raw_row_json TEXT,
        reason VARCHAR(200)
    ) {engine_clause};
    """

def get_connection(args):
    if args.engine == "sqlite":
        import sqlite3
        conn = sqlite3.connect(args.db)
        conn.execute("PRAGMA foreign_keys = ON")
        return conn
    else:
        import mysql.connector
        return mysql.connector.connect(
            host=args.host, user=args.user, password=args.password,
            database=args.database
        )

def qmark(engine, sql):
    """MySQL uses %s placeholders, sqlite uses ?."""
    return sql if engine == "sqlite" else sql.replace("?", "%s")

def load(people, rejects, args):
    import json
    conn = get_connection(args)
    cur = conn.cursor()

    for stmt in get_ddl(args.engine).split(";"):
        if stmt.strip():
            cur.execute(stmt)

    skill_ids = {}

    def get_skill_id(name):
        if name in skill_ids:
            return skill_ids[name]
        cur.execute(qmark(args.engine, "SELECT skill_id FROM skills WHERE skill_name=?"), (name,))
        row = cur.fetchone()
        if row:
            sid = row[0]
        else:
            cur.execute(qmark(args.engine, "INSERT INTO skills (skill_name) VALUES (?)"), (name,))
            sid = cur.lastrowid
        skill_ids[name] = sid
        return sid

    for p in people:
        cur.execute(qmark(args.engine, """
            INSERT INTO people (name, email, phone,
                                 city, matched_sources)
            VALUES (?, ?, ?, ?, ?)
        """), (p["canonical_name"], p["canonical_email"], p["canonical_phone"],
               p["canonical_city"], ",".join(p["sources"])))
        person_id = cur.lastrowid

        for m in p["members"]:
            if m["source"] == "source1":
                cur.execute(qmark(args.engine, """
                    INSERT INTO naukri_applications
                    (person_id, source_row_ref, raw_full_name, email, phone, city,
                     experience_years, current_ctc, applied_date)
                    VALUES (?,?,?,?,?,?,?,?,?)
                """), (person_id, m["row_ref"], m["raw_name"], m["email"], m["phone"],
                       m["city"], m["experience_years"], m["current_ctc"], m["applied_date"]))
            elif m["source"] == "source2":
                cur.execute(qmark(args.engine, """
                    INSERT INTO gig_worker_profiles
                    (person_id, source_row_ref, raw_full_name, email, city, status,
                     rate_amount, rate_unit)
                    VALUES (?,?,?,?,?,?,?,?)
                """), (person_id, m["row_ref"], m["raw_name"], m["email"], m["city"],
                       m["status"], m["rate_amount"], m["rate_unit"]))
            elif m["source"] == "source3":
                cur.execute(qmark(args.engine, """
                    INSERT INTO cbnexus_contacts
                    (person_id, source_row_ref, raw_full_name, phone, city, verified,
                     projects_completed)
                    VALUES (?,?,?,?,?,?,?)
                """), (person_id, m["row_ref"], m["raw_name"], m["phone"], m["city"],
                       m.get("verified"), m.get("projects_completed")))

            for skill in m.get("skills", []):
                sid = get_skill_id(skill)
                try:
                    cur.execute(qmark(args.engine, """
                        INSERT INTO person_skills (person_id, skill_id, source)
                        VALUES (?,?,?)
                    """), (person_id, sid, m["source"]))
                except Exception:
                    pass  # duplicate combo, ignore

    for source, row_ref, raw, reason in rejects:
        cur.execute(qmark(args.engine, """
            INSERT INTO rejected_rows (source_file, source_row_ref, raw_row_json, reason)
            VALUES (?,?,?,?)
        """), (source, row_ref, json.dumps(raw), reason))

    conn.commit()
    return conn

# --------------------------------------------------------------------------
# 5. MAIN
# --------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", choices=["mysql", "sqlite"], default="mysql")
    ap.add_argument("--db", default="people.db", help="sqlite file path")
    ap.add_argument("--host"); ap.add_argument("--user")
    ap.add_argument("--password"); ap.add_argument("--database")
    ap.add_argument("--src1", required=True)
    ap.add_argument("--src2", required=True)
    ap.add_argument("--src3", required=True)
    args = ap.parse_args()

    rejects = []
    s1 = read_source1(args.src1, rejects)
    s2 = read_source2(args.src2, rejects)
    s3 = read_source3(args.src3, rejects)
    people = build_master_people(s1, s2, s3)

    load(people, rejects, args)

    n_multi = sum(1 for p in people if len(p["sources"]) > 1)
    n_all3 = sum(1 for p in people if len(p["sources"]) == 3)
    print(f"Rows read           : {len(s1)+len(s2)+len(s3)} "
          f"(source1={len(s1)}, source2={len(s2)}, source3={len(s3)})")
    print(f"Rows rejected        : {len(rejects)}")
    print(f"Unique people        : {len(people)}")
    print(f"  matched >=2 sources : {n_multi}")
    print(f"  matched all 3       : {n_all3}")
    print(f"  single-source only  : {len(people) - n_multi}")

if __name__ == "__main__":
    main()
