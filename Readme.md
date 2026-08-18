 # People Data Pipeline — 3-Source Deduplication into MySQL

An ETL pipeline that merges three separate people datasets — job
applicants, gig workers, and contacts — into one clean, deduplicated MySQL
database.

## Stuch log
1. NO common column in all three files. 
2. Data Quality issue. Need to fix data quality for process futher 


Email links file 1 and file 2
Phone links file 1 and file 3
The same person can appear in one, two, or all three files, and the pipeline
needs to resolve all of them into a single record per real person.

## Approach

- **Clean & normalize** phone numbers, emails, city names, dates, and skill
  lists (handles mixed formats like `+91-9000000131` vs `09000000131`, and
  aliases like `Gurgaon`/`Gurugram`).
- **Match** people using a deterministic **union-find over normalized email
  + phone** — two rows are the same person only if they share an exact
  normalized key. Name/city alone is deliberately *not* used as a merge key,
  since the data contains two different real people who share a name and
  city (matching on name would have silently merged them).
- **Quarantine**, rather than drop, structurally broken rows (blank rows,
  column-shifted rows, a stray duplicated header row).
- **Load** into a normalized MySQL schema: one master `people` table plus a
  detail table per source, so every original row is traceable back to its
  file and line number.

Full reasoning and the alternatives considered at each step are in
[`DESIGN_NOTES.md`](DESIGN_NOTES.md).

## Result (on the provided CSVs)

```
Rows read            : 102  (source1=42, source2=30, source3=30)
Rows rejected        : 3
Unique people         : 60
  matched >=2 sources : 25
  matched all 3        : 15
  single-source only   : 35
```

## Files

| File | What it is |
|---|---|
| `schema.sql` | MySQL DDL for the full schema |
| `etl_pipeline.py` | The pipeline — works against MySQL or SQLite |
| `DESIGN_NOTES.md` | Step-by-step design write-up: issues found, alternatives considered, why this approach was chosen |
| `database_viewer.html` | Open in any browser to see the merged result, no install needed |
| `people_demo.db` | The actual SQLite output of a real run, browsable with [DB Browser for SQLite](https://sqlitebrowser.org/dl/) |
| `GETTING_STARTED.md` | Beginner walkthrough: viewing the data, re-running the pipeline, GitHub setup |

## Quick start

```bash
python3 etl_pipeline.py --engine sqlite --db people.db \
    --src1 source1_naukri_applicants.csv \
    --src2 source2_gig_workers.csv \
    --src3 source3_cbnexus_contacts.csv
```
# Task 4 Data quality issue
1. Inconsistent phone formats
2. Inconsistent email case
3. Inconsistent city name like gurgaon , gurugram 
5. Duplicate header row in source 3 file
6. Duplicate row in same file
7. record are put in differnt filed like email field has name ...
8. same name but different record with different number ,city 