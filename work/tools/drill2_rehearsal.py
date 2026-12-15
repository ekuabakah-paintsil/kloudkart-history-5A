"""
drill2_rehearsal.py - rehearses drill 2 ("a column changes in a new export") safely, in seconds.

Run:  docker compose exec spark spark-submit /home/jovyan/work/tools/drill2_rehearsal.py
      (spark-submit, not python: common.py imports pyspark, which plain python here does not have)

For each case it copies ONE existing clickstream file, changes one column, drops the copy beside
the history as a new export, runs the pipeline's own export check (the first thing every run does),
prints what the check said, and deletes the copy again. The generator's files are only read.
  1. a renamed column        (price_pesewas -> price_ghs)
  2. a retyped column        (price_pesewas as text)
  3. same column, new values (cart adds written as 'basket_add')
A last clean check shows the history is back to normal.
"""
import glob
import os
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# the jobs folder next to this tools folder, wherever the project sits
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import common as C  # noqa: E402

# the newest platform clickstream file is the template for the fake export
src = sorted(glob.glob(f"{C.DATA_ROOT}/clickstream/ingest_date=*/*.parquet"))[-1]
# ParquetFile reads just this file: read_table on a path inside 'ingest_date=...' would also add
# the folder name as an extra column, which the check would (rightly) reject on its own
table = pq.ParquetFile(src).read()
# the fake export goes in a NEW folder, the way a new day's export would arrive
folder = f"{C.DATA_ROOT}/clickstream/ingest_date=2099-01-01"
fake = f"{folder}/drill2_rehearsal.parquet"


def price_as_text(t):
    i = t.schema.get_field_index("price_pesewas")
    return t.set_column(i, "price_pesewas", pc.cast(t.column(i), pa.string()))


def new_word(t):
    i = t.schema.get_field_index("event_type")
    # both storefront spellings of a cart add become a word the pipeline has never seen
    col = pc.replace_substring(pc.replace_substring(t.column(i), "cart_add", "basket_add"), "add_to_cart", "basket_add")
    return t.set_column(i, "event_type", col)


cases = [
    ("renamed column", lambda t: t.rename_columns(["price_ghs" if c == "price_pesewas" else c for c in t.column_names])),
    ("retyped column", price_as_text),
    ("same column, new values", new_word),
]

print(f"template file: {os.path.relpath(src, C.DATA_ROOT)} ({table.num_rows:,} rows)")
for name, change in cases:
    os.makedirs(folder, exist_ok=True)
    pq.write_table(change(table), fake)
    print(f"\n=== case: {name}  ({time.strftime('%H:%M:%S')})")
    try:
        C.check_exports()
        print("NOT CAUGHT: the check passed")             # this would be the silent failure
    except C.ExportChanged as e:
        print(e)
    finally:
        # always take the fake export away again, even if something above failed
        os.remove(fake)
        os.rmdir(folder)

print(f"\n=== clean check after removing the fake file  ({time.strftime('%H:%M:%S')})")
print(C.check_exports())
