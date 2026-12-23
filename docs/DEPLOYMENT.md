# DataCore Deployment Guide

This document describes how to deploy DataCore into a production environment using either Docker Compose or Kubernetes.

## Prerequisites

- For Docker Compose: Docker and Docker Compose installed on the host.
- For Kubernetes: A running Kubernetes cluster (v1.20+) and `kubectl` configured.
- (Optional but Recommended) Domain name and SSL/TLS certificates configured.
- S3-compatible storage (AWS S3, MinIO, etc.) for persistent message storage.

---

## 1. Environment Configuration

Regardless of the deployment method, configure the environment variables and the `config.toml` file.

1. **Environment Variables**: Use the provided `.env.production.example` as a template.
   ```bash
   cp .env.production.example .env.production
   # Edit .env.production and set proper credentials (S3 keys, JWT secret, etc.)
   ```

2. **App Config**: Review `config.production.toml` and adjust `advertised_host` to match your production domain.

---

## 2. Deployment via Docker Compose

Docker Compose is suited for single-node deployments or simple VM setups. We provide a `docker-compose.production.yml` that includes DataCore and an essential monitoring stack (Prometheus, Grafana, Loki, Alertmanager, OpenTelemetry Collector).

### Steps:

1. SSH into your production server.
2. Clone the repository and navigate to the project directory.
3. Prepare the `.env` file (e.g. from `.env.production`).
4. Start the stack:
   ```bash
   docker-compose -f docker-compose.production.yml --env-file .env.production up -d
   ```
5. Check logs to ensure services are running:
   ```bash
   docker-compose -f docker-compose.production.yml logs -f datacore
   ```

**Note:** The automated script `scripts/deploy.sh` can be used to streamline this process on a target server.

---

## 3. Deployment via Kubernetes

For high availability and scalability, deploying via Kubernetes is recommended.

The `k8s/` directory contains all necessary manifests.

### Steps:

1. **Create Namespace**:
   ```bash
   kubectl apply -f k8s/namespace.yaml
   ```

2. **Configure Secrets**:
   Update `k8s/secret.yaml` with your base64 encoded secrets (or use a secret management tool like ExternalSecrets/Vault).
   ```bash
   kubectl apply -f k8s/secret.yaml
   ```

3. **Deploy ConfigMap**:
   Review `k8s/configmap.yaml` and apply it:
   ```bash
   kubectl apply -f k8s/configmap.yaml
   ```

4. **Deploy Application & Service**:
   ```bash
   kubectl apply -f k8s/deployment.yaml
   kubectl apply -f k8s/service.yaml
   ```

5. **Configure Ingress**:
   Edit `k8s/ingress.yaml` to match your domain and TLS settings, then apply:
   ```bash
   kubectl apply -f k8s/ingress.yaml
   ```

### Monitoring in Kubernetes

If you have Prometheus Operator installed, you can enable monitoring by applying the ServiceMonitor and PrometheusRule:

```bash
kubectl apply -f k8s/monitoring/servicemonitor.yaml
kubectl apply -f k8s/monitoring/prometheusrule.yaml
```

---

## 4. CI/CD Integration

This project uses GitHub Actions for continuous integration and deployment.

- **Docker Image Publishing**: The `.github/workflows/release.yml` is configured to build and push multi-platform Docker images (`linux/amd64`, `linux/arm64`) to GitHub Container Registry (ghcr.io) whenever a new tag (e.g., `v1.0.0`) is pushed.
- **Production Deployment**: You can trigger a deployment to the production server by manually running the "Deploy to Production" workflow defined in `.github/workflows/deploy.yml`.

Ensure that the necessary GitHub Secrets (`PROD_SSH_PRIVATE_KEY`, `PROD_SSH_USER`, `PROD_SSH_HOST`) are set in your repository settings.
