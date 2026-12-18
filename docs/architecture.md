# Architecture

![Architecture](architecture.svg)

The processor commits offsets only after window state is updated and DLQ messages are flushed (at-least-once). Prometheus scrapes its metrics; Alertmanager routes alerts to Slack; Grafana is provisioned with a dashboard.
