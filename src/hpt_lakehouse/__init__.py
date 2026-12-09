"""Hospital Price Transparency Lakehouse.

A Medallion (Bronze -> Silver -> Gold) lakehouse built with PySpark + Delta Lake
that turns hospital Machine Readable Files (MRFs) and synthetic encounter data
into queryable price-transparency marts.

The data shipped in ``data/raw`` is SYNTHETIC sample data modelled on the real
CMS hospital price-transparency (MRF v3) schema. It is not real hospital data.
The pipeline code itself is written to accept real MRF files (tall CSV, wide
CSV and JSON) — see ``mrf_loader``.
"""

__version__ = "1.0.0"
