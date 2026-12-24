# SigmaOS-bigdata

Distributed data processing primitives — partitioning strategies, job tracking, and dataset statistics with a JSON-backed job store

SigmaOS component built with Rust, following SOLID principles, modularity,
fail-fast error handling, and secure defaults.

## Structure

- `src/lib.rs` — library implementation
- `src/main.rs` — CLI entry point
- `docs/` — architecture, principles, API, testing, security docs

## Principles

SOLID, DRY, KISS, YAGNI, fail-fast, defensive programming, information hiding,
encapsulation, abstraction, layered design, race-free concurrency, deterministic
testing, reproducible builds, secure defaults, least privilege.

## License

GPL-3.0-or-later
## Documentation

Wiki documentation is available in the SigmaOS Wiki Staging repository:

- [SigmaOS Wiki Staging](https://github.com/AaryanSinghChauhan09/sigmaos-wiki-staging#SigmaOS-bigdata) - Full Wiki documentation for all SigmaOS components

## What's next

- Harden edge cases, extend differential tests against the reference behavior, and wire the component into the ISO image / dependent suites.
- Agent entry points: `AGENTS.md` (rules), `STATUS.md` (current state + fleet connections), `COMPONENT.toml` (contract), `wiki/` (full docs).

## See Also

Related SigmaOS **Data** repositories:

- [SigmaOS-bi-analytics](https://github.com/AaryanSinghChauhan09/SigmaOS-bi-analytics) — Business intelligence metrics and dashboards — count/sum/avg/min/max/group-by aggregations over JSON record datasets
- [SigmaOS-data-wrangling](https://github.com/AaryanSinghChauhan09/SigmaOS-data-wrangling) — ETL pipeline engine — declarative filter/map/aggregate/sort/limit/dedup pipelines over JSON records
- [SigmaOS-eda](https://github.com/AaryanSinghChauhan09/SigmaOS-eda) — Exploratory data analysis primitives — CSV parsing, column statistics, correlation, and missing-value counts
- [SigmaOS-ml-dl](https://github.com/AaryanSinghChauhan09/SigmaOS-ml-dl) — Foundational ML primitives — linear regression with batch gradient descent, feature standardization, and regression metrics
- [SigmaOS-notebooks](https://github.com/AaryanSinghChauhan09/SigmaOS-notebooks) — Jupyter notebook (.ipynb) handling — parses notebook JSON into structured cells; includes a Jupyter launcher
- [SigmaOS-rdbms](https://github.com/AaryanSinghChauhan09/SigmaOS-rdbms) — Database interoperability primitives — SQL identifier quoting per dialect and connection-string parsing
