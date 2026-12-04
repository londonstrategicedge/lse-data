"""Macro economics: find a series, read it as rows, export it as a file.

Usage:
    LSE_API_KEY=lse_live_... python macro_series.py
"""

from lse import LSE

client = LSE()

# The catalogue: kinds and countries, then a page of US observation series.
summary = client.macro_catalogue()
print([(k["kind"], k["series"]) for k in summary["kinds"]])
page = client.macro_catalogue("observation", country="US", q="inflation", limit=5)
for s in page["series"]:
    print(f"  {s['code']:<36} {s['name']:<40} {s['frequency']:<10} {s['first']} to {s['last']}")

# One series as (date, value) rows: a yield by its tenor, an observation by its code.
print(client.series("US10Y", order="desc", limit=3))
print(client.series("US.core_inflation_rate", start="2026-01-01"))

# Read the dates available on this key and download the same observations.
series = client.macro_series("observation", "US.core_inflation_rate")
print(len(series["rows"]), "rows from", series["from"], "to", series["to"])
path = client.macro_export("observation", "US.core_inflation_rate", series["from"], series["to"], format="csv")
print("saved", path)
