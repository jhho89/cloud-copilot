# Cost Copilot Service

AI-powered GCP cost optimization using multi-agent collaboration

## Overview

The Cost Copilot service uses Google ADK agents to help you discover wasted resources and reduce cloud costs. It combines resource discovery with cost analysis to provide actionable, quantified recommendations.

## Architecture

```
Cost Copilot (Orchestrator)
├── CostDiscoveryAgent    - Finds idle VMs, unattached disks, unused IPs
└── CostAnalysisAgent     - VM rightsizing, CUDs, storage optimization
```

### Agents

**1. Cost Copilot (Root Agent)**
- Orchestrates discovery and analysis
- Synthesizes recommendations
- Prioritizes optimizations by impact

**2. Cost Discovery Agent**
- Lists accessible GCP projects
- Scans compute resources (VMs, disks, IPs)
- Finds idle resources (< 5% CPU utilization)
- Identifies unattached disks and idle static IPs
- Estimates waste in dollars

**3. Cost Analysis Agent**
- Analyzes VM rightsizing opportunities (Recommender API)
- Suggests Committed Use Discounts (25-55% savings)
- Reviews storage optimization strategies
- Calculates total potential savings
- Queries the BigQuery billing export for real cost breakdowns and anomalies
- Estimates database idle-cost impact from a supplied `cloud-copilot.dba.idle-cost.v1` envelope

## Features

✅ **Resource Discovery**
- Idle VM detection (CPU monitoring)
- Unattached disk scanning
- Idle static IP identification
- Multi-project support

✅ **Cost Analysis**
- VM rightsizing recommendations
- CUD opportunity analysis
- Storage class suggestions
- Savings estimation
- BigQuery billing-export cost breakdowns by service, SKU, project and date
- Daily cost anomaly detection
- Database idle-impact modeling from DBA envelopes, with GKE system-label attribution

✅ **Actionable Recommendations**
- Dollar-quantified savings
- Prioritized action plans
- Specific resource names
- Risk assessment

## Quick Start

### Local Development

```bash
# 1. Install dependencies
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 2. Set up environment
cp .env.example .env
# Edit .env and add GOOGLE_API_KEY

# Set the BigQuery billing export target (see docs/BIGQUERY-BILLING-EXPORT.md)
# BILLING_EXPORT_PROJECT=your-project-id
# BILLING_EXPORT_DATASET=your_billing_dataset
# BILLING_EXPORT_TABLE=gcp_billing_export_v1_0X9ABC-DEF123

# 3. Authenticate with GCP (for ADC)
gcloud auth application-default login

# 4. Run the service
adk web src/agents --port 8001 --host 0.0.0.0
```

Access at: http://localhost:8001

### Required GCP Permissions

The service account needs:
- `roles/compute.viewer` - View compute resources
- `roles/monitoring.viewer` - Access metrics
- `roles/recommender.viewer` - Get optimization recommendations
- `roles/billing.viewer` - Access billing data
- `roles/resourcemanager.projectViewer` - List projects
- `roles/bigquery.jobUser` and `roles/bigquery.dataViewer` - Query the billing export

### Example Queries

```
"Help me reduce my GCP costs"
"Show me all idle resources in project hunt3r"
"Find unattached disks"
"What are my VM rightsizing opportunities?"
"Suggest committed use discounts"
"Estimate my potential cost savings"
```

## Tools Reference

### Cost Discovery Tools

- `list_accessible_projects()` - List all accessible GCP projects
- `scan_compute_resources(project_id)` - Overview of VMs, disks, IPs
- `find_idle_resources(project_id, days=7)` - VMs with < 5% CPU
- `list_unattached_disks(project_id)` - Orphaned persistent disks
- `list_idle_static_ips(project_id)` - Unused IP addresses

### Cost Analysis Tools

- `get_billing_account_for_project(project_id)` - Verify billing access
- `get_cost_breakdown(project_id, group_by, days, end_date)` - Query the BigQuery billing export
- `detect_billing_anomalies(project_id, days, threshold_pct)` - Daily cost anomaly detection
- `analyze_vm_rightsizing(project_id)` - Recommender API suggestions
- `suggest_committed_use_discounts(project_id)` - CUD opportunities
- `estimate_cost_savings(summary)` - Calculate potential savings
- `analyze_storage_costs(project_id)` - Storage optimization guide
- `estimate_database_cost_impact(idle_assessment, days=30, end_date=None, project_id=None, output_mode="markdown")` - Attribute database billing and model marginal savings for every workload in a DBA envelope; ClickHouse and ScyllaDB cluster envelopes use one whole-unit decision

### Database Idle Impact

The database tool is envelope-driven. It accepts the DBA schema
`cloud-copilot.dba.idle-cost.v1` only, validates the workloads, metrics, status,
window, and project fields defensively, and never discovers pods or queries
Kubernetes. It also makes no mutation calls. It models every workload in
`data.workloads`; results include a `workloads` array, while the legacy
first-workload fields remain at the top level for compatibility.

Billing attribution uses these GKE cost-allocation system labels:

| Result field | Billing-export label |
| --- | --- |
| `cluster` | `goog-k8s-cluster-name` |
| `cluster_location` | `goog-k8s-cluster-location` |
| `namespace` | `goog-k8s-namespace` |
| `workload` | `goog-k8s-workload-name` |
| `workload_type` | `goog-k8s-workload-type` |
| `node_pool` | `goog-k8s-node-pool-name` |

The tool reports observed cost, projected 30-day cost, compute cost, marginal
savings scenarios, protected costs, confidence, and missing evidence. Totals
are never mixed across currencies. If cost allocation is disabled or labels are
absent, `billing_attribution.status` is `unavailable`; the tool does not
fabricate node-level spend.

Savings remain conservative:

- **Autopilot**: pod-request compute attributable to the workload is marginal
  for approved idle hours. PVC and backup costs remain.
- **Standard GKE**: workload attribution is not savings by itself. Marginal
  compute savings require evidence that the database is the last removable
  non-DaemonSet workload on a node and that remaining pods fit on existing nodes
  in the same node pool. Otherwise the result is a consolidation opportunity with
  zero or unavailable savings.
- **Scheduled shutdown**: savings are proportional to approved off-hours, minus
  restart/warm-up cost, using minimum run-length assumptions.
- **Permanent decommission**: only marginal compute is savings. Persistent
  storage, backups, snapshots, load balancers, and static IPs remain visible and
  are not counted.

For a ClickHouse envelope with `metadata.assessment_unit="cluster"`, Cost Copilot
aggregates billing attribution across all member pods and Keeper, keeps per-pod
results as transparency rows, and models savings only for decommissioning the
whole cluster, approved scheduled shutdown, or dedicated/tainted node-pool
consolidation. Keeper compute is protected. A single replica removal is always
reported as zero savings and owner-approval right-sizing. Object storage, backups,
cross-cluster consumers, and missing attribution remain explicit evidence gaps.

For ScyllaDB, the same whole-cluster decision applies across every member node.
Cost Copilot aggregates billing attribution by member controller/pod, prefers
dedicated node-pool evidence, and keeps local-SSD billing as protected storage.
Scylla Manager compute is protected and shown in `protected_costs`.
`scheduled_shutdown` is `not_applicable` for local-SSD clusters because stopping
those nodes loses local data. A single node removal is always reported as zero
savings and owner-approval right-sizing. Datacenter assessments and CPU evidence
are additive transparency fields.

## Deployment

### Cloud Run

```bash
# Build and deploy
gcloud builds submit --config ../../cloudbuild.yaml

# Or deploy individually
gcloud run deploy cost-optimizer \
  --source . \
  --region europe-west1 \
  --memory 512Mi \
  --min-instances 0 \
  --max-instances 3 \
  --set-env-vars GOOGLE_API_KEY=${GOOGLE_API_KEY}
```

### A2A Integration

This service can be called by other agents (like K8s Copilot) via A2A protocol:

```python
from google.adk.a2a import RemoteAgent

# In another service
cost_copilot_url = os.getenv("COST_COPILOT_URL")
CostCopilotRemote = RemoteAgent(cost_copilot_url)

# Use as sub-agent
KubernetesCopilot = Agent(
    sub_agents=[..., CostCopilotRemote]
)
```

## Limitations

- **Cost Breakdown**: Requires BigQuery billing export (see docs/BIGQUERY-BILLING-EXPORT.md)
- **Recommender API**: Needs 24-48 hours of data collection
- **Zone/Region Scanning**: Limited to top 10 zones for performance
- **Read-Only**: No automated actions (recommendations only)
- **Database Idle Impact**: Requires a caller-provided DBA envelope and GKE cost
  allocation labels; it does not discover pods or query Kubernetes

## Future Enhancements

- [ ] CostActionAgent for safe automation
- [ ] Cloud Storage analysis tools
- [ ] GKE cost breakdown
- [ ] Cost alerts and notifications
- [ ] Historical cost trends

## Contributing

Part of the [CloudCopilot](../../README.md) platform.

## License

MIT License - See [../../LICENSE](../../LICENSE)
