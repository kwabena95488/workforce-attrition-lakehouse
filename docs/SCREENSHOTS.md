# Screenshot provenance & regeneration

All six README images live in `docs/img/` and were generated from a real
`make run-all` on the full 10K-employee synthetic dataset.

| Filename | Source | How to regenerate |
|----------|--------|-------------------|
| `docs/img/architecture.png` | Medallion architecture (Mermaid) | Render [`docs/architecture.mmd`](./architecture.mmd): `mmdc -i docs/architecture.mmd -o docs/img/architecture.png -s 2`, or screenshot the diagram at the top of the README. |
| `docs/img/dbt-lineage.png` | dbt DAG, built from the real `target/manifest.json` dependencies | After `make dbt-docs`, the interactive graph is also browsable: `cd dbt_workforce && dbt docs serve --profiles-dir .` → http://localhost:8080 → lineage-graph button (bottom-right). |
| `docs/img/gold-attrition.png` | Live query against `default_gold.fct_attrition_risk` (risk distribution + top-risk rows) | `make run-all`, then query via beeline / any JDBC client and screenshot. Values are in [`sample_outputs.md`](./sample_outputs.md). |
| `docs/img/gold-profile.png` | Live query against `default_gold.dim_employee_profile` | same as above |
| `docs/img/tests-green.png` | Actual output of `make test-docker` (50 pytest) + `dbt build` (75 nodes) | `make test-docker && make dbt-run` |
| `docs/img/spark-ui.png` | Live Spark Master UI | `make up`, then open http://localhost:8090 (worker + Thrift JDBC server visible) |

Other UIs worth a look while the stack is up:
- Spark Worker UI — http://localhost:8081
- Spark Application UI (during a job) — http://localhost:4040
