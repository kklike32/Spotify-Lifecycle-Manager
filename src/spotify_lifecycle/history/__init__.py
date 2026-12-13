"""Canonical listening history: one row per play, stored as Pacific-year files in S3.

- `rows`: row format, export sanitizer, time helpers and the counting rule.
- `reconcile`: dedup, double-entry collapse, export/pipeline matching and invariants.
- `store`: S3 layout, gzip JSON lines and conditional writes.
- `merge`: the daily merge of new pipeline plays used by the aggregate Lambda.
"""
