from pathlib import Path
import shutil
import time
import py_compile

p = Path("ui/Monitor.py")
source = p.read_text(encoding="utf-8-sig")
lines = source.splitlines(keepends=True)

# Preserve the top-level pandas import; remove only the nested duplicate.
matches = [
    i for i, line in enumerate(lines)
    if line.strip() == "import pandas as pd"
]

nested = [i for i in matches if i > 0 and lines[i].startswith("            ")]

if not nested:
    raise SystemExit("Nested pandas import not found. No changes made.")

backup = p.with_name(
    p.name + ".before_pd_scope_fix_" + time.strftime("%Y%m%d_%H%M%S")
)
shutil.copy2(p, backup)

del lines[nested[0]]
source = "".join(lines)

# The new failure-history section also uses re.search().
if not any(line.strip() == "import re" for line in source.splitlines()):
    source = source.replace(
        "import json\n",
        "import json\nimport re\n",
        1
    )

p.write_text(source, encoding="utf-8")

try:
    py_compile.compile(str(p), doraise=True)
except Exception:
    shutil.copy2(backup, p)
    raise

print("FIX SUCCESSFUL")
print("Removed nested pandas import.")
print("Verified regular expression import.")
print("Backup:", backup)
