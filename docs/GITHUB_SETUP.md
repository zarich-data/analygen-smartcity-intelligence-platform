# GitHub Setup Guide

## Repository Secrets

Set the following secrets in **Settings → Secrets and variables → Actions**:

| Secret | Description | Example |
|--------|-------------|---------|
| `DOCKER_USERNAME` | Docker Hub username | `analygen` |
| `DOCKER_PASSWORD` | Docker Hub token | (generate at hub.docker.com) |
| `MINIO_ACCESS_KEY` | MinIO/S3 access key | `analygen` |
| `MINIO_SECRET_KEY` | MinIO/S3 secret | `analygen123` |
| `POSTGRES_CONN` | Postgres connection string | `postgresql://analygen:pw@host/db` |
| `AIRFLOW_FERNET_KEY` | Fernet key for Airflow | (generate — see SETUP_GUIDE) |
| `SLACK_WEBHOOK_URL` | Slack alert webhook (optional) | `https://hooks.slack.com/...` |

## Branch Protection Rules

Go to **Settings → Branches → Add rule** for `main`:

- ✅ Require a pull request before merging
- ✅ Require status checks to pass before merging
  - Required checks: `test`, `lint`, `dbt-compile`
- ✅ Require branches to be up to date before merging
- ✅ Include administrators

## CI/CD Pipeline Overview

The GitHub Actions workflow (`.github/workflows/ci_cd.yml`) runs on every PR and push to `main`:

```
Push / PR
    │
    ├── lint          (ruff, mypy)
    ├── test-unit     (pytest tests/unit/)
    ├── dbt-compile   (dbt compile --no-version-check)
    └── build-push    (Docker image → registry)  [main only]
```

## Setting Up Pre-commit Hooks

```bash
pip install pre-commit
pre-commit install
# Now on every git commit: ruff lint + format check runs automatically
```

## First Push

```bash
git init
git remote add origin https://github.com/<your-org>/analygen-smartcity-intelligence-platform.git
git add .
git commit -m "feat: initial platform implementation"
git push -u origin main
```
