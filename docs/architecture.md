# Architecture and compatibility review

## Implemented boundaries

Python 3.11 and pinned PyArrow/PyYAML create the landing batch; the validator verifies checksums, source schemas, keys and basic MES/AOI reconciliation. Databricks Free Edition serverless Spark/Delta has now executed the one-day Bronze/Silver/Gold workflow twice with stable counts and once with a late correction that updated historical Silver and Gold results. Auto Loader telemetry checkpoints and managed Unity Catalog tables are verified. Azure and Fabric runtimes remain untested.

## Compatibility decisions before cloud work

- **Free Edition storage:** The blueprint's ADLS landing path is an Azure-specific option. A Free Edition implementation must use storage and ingestion methods supported by that account; arbitrary ADLS access is not assumed. Verify actual workspace capabilities before writing a bundle profile.
- **Spark/Delta runtime:** Databricks Free Edition serverless Spark/Delta and Auto Loader were tested in the target workspace. Local PyArrow remains a source-data tool, not a claim of Spark/Delta parity. Azure-specific runtime APIs, CDF and external-storage permissions remain untested.
- **Fabric interchange:** Delta protocol/table features, shortcut permissions and refresh behavior need target-tenant verification. A compatible snapshot copy/import is the fallback. No Fabric trial has been activated.
- **Time zones:** UTC event time and plant-local shift date are distinct. Daylight-saving boundaries can create 23 or 25-hour local dates; the current generator's fixed 1,440 slots need redesign or an explicit date restriction before DST transition demonstrations.
- **Metric grains:** MES quantities exist at each serial machine. Line throughput must use the designated final station. AOI attempts must be reduced to unique units for FPY and defective PPM. OEE rollups must aggregate numerators/denominators, not mean percentages.
- **Anomaly accounting:** Independently sampled conditions overlap and emitted duplicates repeat them. The executed Silver pipeline records disjoint accepted, duplicate and rejected outcomes: 66,058 Bronze telemetry rows = 1,258 duplicates + 63,692 accepted + 1,108 rejected on the baseline run. The source validator's anomaly counters remain descriptive and overlapping.
- **Cost and region:** The €20/month target is a planning assumption. Region availability, student eligibility, current prices, DBU and VM charges, storage, networking, tax and Fabric licensing remain unverified. No paid resource should be provisioned without explicit approval.

The local generator deliberately uses immutable landing files. Production ingestion needs atomic batch publication or a completion marker to avoid reading partially written files. The manifest is written only after all files, but Phase 2 must still handle crashes before publication and checksum failures.
