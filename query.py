import sqlite3
import datetime
import dataclasses
from typing import Optional

def query_intermittent_results(conn, issue_number=None, cutoff=None):
    c = conn.cursor()
    if cutoff is not None and issue_number is not None:
        c.execute("SELECT * FROM intermittent_result WHERE issue_number = ? AND timestamp >= ?", (issue_number, cutoff))
    elif cutoff is not None:
        c.execute("SELECT * FROM intermittent_result WHERE timestamp >= ?", (cutoff,))
    elif issue_number is not None:
        c.execute("SELECT * FROM intermittent_result WHERE issue_number = ?", (issue_number,))
    else:
        c.execute("SELECT * FROM intermittent_result")
    results = c.fetchall()
    return results

def last_appearance(conn, test_name: str):
    c = conn.cursor()
    c.execute("SELECT * FROM intermittent_result WHERE test_name = ? ORDER BY timestamp DESC LIMIT 1", (test_name,))
    result = c.fetchone()
    return result

def get_all_issues(conn):
    c = conn.cursor()
    c.execute("SELECT DISTINCT issue_number FROM intermittent_result WHERE issue_number IS NOT NULL")
    issues = c.fetchall()
    return [issue[0] for issue in issues]

def earliest_result(conn):
    c = conn.cursor()
    c.execute("SELECT * FROM intermittent_result ORDER BY timestamp ASC LIMIT 1")
    result = c.fetchone()
    return result

def num_runs(conn):
    c = conn.cursor()
    c.execute("SELECT COUNT(DISTINCT workflow_id) FROM intermittent_result")
    result = c.fetchone()
    return result[0] if result else 0

@dataclasses.dataclass
class IntermittentResult:
    test_name: str
    issue_number: int
    count: int
    last_appearance: Optional[datetime.datetime]

conn = sqlite3.connect("intermittent_results.db")
now = datetime.datetime.now()
cutoff_date = now - datetime.timedelta(days=60)
print(f"Cutoff date: {cutoff_date}")
print(f"Earliest result in DB: {earliest_result(conn=conn)}")
issues = get_all_issues(conn=conn)
runs = num_runs(conn=conn)
table = []
for issue in issues:
    results = query_intermittent_results(conn, issue_number=issue, cutoff=cutoff_date)
    if len(results) == 0:
        continue
    last_appearance_result = last_appearance(conn, results[0][1])
    table.append(IntermittentResult(
        test_name=results[0][1],
        issue_number=issue,
        count=len(results),
        last_appearance=last_appearance_result[3] if last_appearance_result else None
    ))

# sort table by count descending
table.sort(key=lambda x: x.count, reverse=True)

for row in table:
    print(f"#{row.issue_number} ({row.count}/{runs}) Last Appearance: {row.last_appearance} {row.test_name}")
