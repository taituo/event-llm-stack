# event-llm-stack

Event-driven anomaly detection reference stack that combines Apache Kafka pipelines, Amazon Bedrock (Claude) LLM reasoning, LangFlow flows, and Hetzner-hosted k3s orchestration. The goal is to provide reproducible infrastructure-as-code, containerized services, and human runbooks for quickly prototyping event intelligence on a single virtual machine.

## Features

- **Three illustrative event domains** (orders, logs, sensors) with synthetic producers, anomaly heuristics, and LLM explanations.
- **Modular deployments**: each component deploys as its own container and Kubernetes manifest with standardized topic naming.
- **LangFlow visibility**: flows are versioned alongside code and can be imported for low-code editing while services invoke them at runtime.
- **Notification bridge**: pluggable herald service publishes LLM summaries to Discord or Slack via webhook.
- **Automation ready**: Ansible playbook for k3s bootstrapping plus GitHub Actions scaffolding for image builds and cluster rollouts.

## Repository Layout

```
ansible/            # k3s installation playbook and role
apps/               # Python services (producers, consumers, alert herald)
infra/              # Helm values and Kubernetes manifests
langflow/flows/     # Flow exports for LangFlow UI
tools/              # CLI helpers and automation scripts (placeholder)
docs/               # Human task guides and runbooks
```

## Quick Start

1. **Provision Hetzner VM** (Ubuntu 22.04) with ports 22/80/443 open.
2. **Run Ansible**: `ansible-playbook -i inventories/hetzner.ini ansible/install_k3s.yml` (populate inventory first).
3. **Deploy Kafka stack**: `helm install kafka bitnami/kafka -f infra/kafka/values.yaml -n event-llm` and apply `infra/bootstrap/topics-job.yaml`.
4. **Deploy services**: build and push container images, then `kubectl apply -n event-llm -f infra/apps/` and `infra/langflow/`.
5. **Import LangFlow flows**: open LangFlow UI, import JSON exports, and capture flow IDs for consumers.
6. **Verify alerts**: produce events, check Kafka UI, and confirm Discord notifications.

## Requirements

- AWS account with Bedrock Claude access and programmatic credentials.
- Docker 24+, Helm 3.14+, kubectl, Ansible 2.16+.
- Python 3.11 for local utilities and LangFlow development.

## Next Steps

- Extend synthetic workloads for logs and sensors domains.
- Implement Terraform modules for repeatable infrastructure provisioning.
- Harden CI/CD workflows and add automated testing.
