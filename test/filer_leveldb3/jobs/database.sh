# Processes that change one database in turn, under its locks.
set -eu
cat > job.py <<'PY'
import sqlite3, sys
db = sqlite3.connect("db", timeout=120, isolation_level=None)
if sys.argv[1] == "make":
    db.execute("create table counts (id integer primary key, n integer)")
    db.execute("create table log (who text, i integer, data blob)")
    db.execute("insert into counts values (1, 0)")
elif sys.argv[1] == "check":
    assert db.execute("pragma integrity_check").fetchone() == ("ok",)
    assert db.execute("select n from counts").fetchone() == (100,), db.execute("select n from counts").fetchone()
    assert db.execute("select count(*), count(distinct who) from log").fetchone() == (100, 4)
else:
    for i in range(25):
        db.execute("begin immediate")
        n, = db.execute("select n from counts").fetchone()
        db.execute("insert into log values (?, ?, ?)", (sys.argv[1], i, b"x" * 5000))
        db.execute("update counts set n = ?", (n + 1,))
        db.execute("commit")
PY
python3 job.py make
workers=
for w in a b c d; do python3 job.py $w & workers="$workers $!"; done
for w in $workers; do wait "$w"; done
python3 job.py check
