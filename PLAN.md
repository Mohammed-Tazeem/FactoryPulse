# Implementation plan
Estimated 17–25 focused hours for MVP if access/integration is straightforward; allow extra troubleshooting. Prioritize local verified functionality.

## Phase 1 — local foundation (4–5 h)
- Scaffold repo, dependency lock, config, README, data contracts and deterministic simulator.
- Create one-day data, anomaly fixtures and local pipeline entry point. Implement local Spark/Delta or an explicitly documented compatible local approach.
- Acceptance: reproducible generation, schema/volume checks, passing tests, exact run instructions. Commit no large datasets.

## Phase 2 — Bronze/Silver and cloud preparation (4–6 h)
- Implement incremental ingestion, manifests/checkpoints, dedup, quarantine, MERGE and SCD2. Verify replay and late-arrival scenarios locally.
- Prepare separate Databricks Free and Azure profiles, Terraform and bundle config. Validate platform restrictions and costs.
- Stop for user approval before provisioning any paid resources. Cloud deployment is optional until access available.
- Acceptance: tested transformations, documented cloud prerequisites, real deployment evidence only if executed.

## Phase 3 — Gold and orchestration (4–5 h)
- Build facts/dimensions, KPIs and audit metrics. Implement date-based backfill and job DAG.
- Test denominator edge cases, reconciliation, retry/replay and historical changes. Run full-scale benchmark if resources permit.
- Acceptance: Gold outputs and measured tests, portable snapshot export.

## Phase 4 — analytics (3–5 h)
- Build Streamlit demo using exported snapshots; add four dashboard views.
- Prepare Fabric shortcut/copy integration and Power BI measures. Activate trial only with user approval and eligibility confirmation.
- Acceptance: local dashboard works independently, real metrics and refresh timestamp; Fabric verified or explicitly marked pending.

## Phase 5 — portfolio delivery (2–4 h)
- CI, manual deploy workflow, architecture, runbook, cost notes, screenshots, interview demo script.
- Obtain approval before public deployment. Verify all claims and test results. Document remaining limitations.

## Definition of done
Working end-to-end local pipeline, passing tests, reproducible demo and documented deployment profiles. Cloud/Fabric/public deployment tracked separately and only marked complete with evidence. Optional streaming and ML deferred.

## Initial Codex instruction
Read AGENTS.md, BLUEPRINT.md, PLAN.md and PROGRESS.md. Inspect the repository, identify compatibility risks, and implement Phase 1 autonomously. Run tests and update PROGRESS.md. Prioritize a working MVP over optional features. Do not provision paid resources or activate trials without explicit approval.
