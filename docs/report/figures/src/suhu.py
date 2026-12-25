import collections
import gzip
import json
import statistics as st

w = collections.defaultdict(lambda: collections.defaultdict(list))
for line in gzip.open("data/splits/stream.txt.gz", "rt"):
    p = line.split(" ")
    if len(p) != 8 or not p[4] or p[0] != "2004-03-18":
        continue
    if not "08:30" <= p[1][:5] < "12:30" or p[3] not in ("29", "31", "27", "30", "28", "23"):
        continue
    minute = int(p[1][:2]) * 60 + int(p[1][3:5])
    w[int(p[3])][minute // 5 * 5].append(float(p[4]))
s = {m: {t: round(st.mean(v), 3) for t, v in sorted(d.items())} for m, d in w.items()}
json.dump(s, open("docs/report/figures/src/suhu.json", "w"))
