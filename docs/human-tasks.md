# Human Task Checklist

## Accounts and Access

- Create or verify the AWS account used for Bedrock, enable Claude models, and store programmatic access keys in a secure vault.
- Enrol in Amazon Q Developer/Business trials as needed for support tooling.
- Register Discord (or Slack) workspace and create a dedicated webhook for anomaly alerts.

## Infrastructure Preparation

- Provision a Hetzner Ubuntu VM with sufficient CPU/RAM (≥ 4 vCPU / 8 GB) and open ports 22, 80, and 443.
- Record public IP/DNS information and configure SSH access for automation users.
- Configure Hetzner firewall rules and snapshot schedule after initial setup.

## Configuration Management

- Populate Ansible inventory files with VM connection details and verify SSH connectivity.
- Store AWS and Discord secrets in a password manager; inject them into Kubernetes via sealed or plain Secrets at deploy time.
- Decide on GitHub Container Registry namespace and generate a PAT with `write:packages` scope for CI/CD.

## Operational Readiness

- Enable AWS Budgets alerts to guard against runaway Bedrock spending.
- Document runbooks for alert triage (who is paged, how to mute, escalation path).
- Plan future Terraform ownership (networking, DNS, backups) and assign responsible engineers.
