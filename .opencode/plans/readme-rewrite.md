# Plan: README Rewrite

## Status: APPROVED

## Summary
Replace the current 245-line narrative-heavy README with a concise, visually appealing ~75-line landing page that mirrors the docs site tone.

## Changes

### README.md (full rewrite)

New structure:
1. Centered logo (from docs-site/static/img/logo.svg)
2. Centered "Dovetail" heading
3. Centered tagline: "Scalable etcd-compatible key-value store built on PostgreSQL"
4. Badge row: CI, E2E, Release, Go version, Go Report Card, License
5. "What is Dovetail?" — 2-sentence summary
6. "Features" — 4 bullet items matching docs landing page
7. "Quick Start" — curl one-liner using docker-compose.quickstart.yml + etcdctl example
8. "Kubernetes" — brief note + link to docs
9. "Documentation" — link to azure.github.io/dovetail
10. "Contributing" — 4 make commands + link to AGENTS.md
11. "License" — MIT one-liner
