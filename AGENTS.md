# FactoryPulse — agent instructions
Read BLUEPRINT.md, PLAN.md and PROGRESS.md before making changes. Build a recruiter-ready industrial data engineering platform, not a tutorial. Prioritize a tested end-to-end MVP. Work incrementally, run tests, and update PROGRESS.md after each milestone with actual evidence, decisions and blockers.

- Use only synthetic data; never use employer data or credentials.
- Never provision paid resources, activate trials, deploy publicly or change cloud permissions without explicit approval. Target €20/month excluding paid Fabric; this is a planning target, not a guaranteed cap.
- Default to local execution; keep Free Edition and paid Azure profiles separate. Verify current platform capabilities and regional pricing before cloud deployment. Do not imply Free Edition supports arbitrary ADLS access.
- Keep secrets out of Git, logs and artifacts. Use environment variables, managed identities and workload identity federation where supported.
- Prefer reusable Python modules, explicit schemas, deterministic generators, incremental processing and automated tests. Notebooks should be thin entry points.
- Never invent benchmark results, deployment status or screenshots. Clearly mark mock data and unimplemented features.
- Keep optional services out of the MVP. Document tradeoffs and manual setup. Public demo must use sanitized synthetic snapshots, never live privileged credentials.
- Before completion run lint and relevant tests, summarize changes and provide exact run commands.
