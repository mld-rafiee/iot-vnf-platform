# Phase 6: Data quality (real-time)

## Status: Complete ✅

## Overview

Phase 6 makes the live data in Prometheus checkable. Four rules run inside
Prometheus every 5 seconds and raise an alert when the data of a VNF cannot
be trusted. The long-term data is checked by dbt (Phase 5); this phase covers
the data that online learning and scaling agents use.

```text
VNFs, IoT server, cAdvisor, node-exporter ──scrape every 1 s──► Prometheus
                                                                   │ rules, every 5 s
                                                                   ▼
                                       ALERTS{alertstate="firing"}  +  Prometheus UI → Alerts
                                                                   │
                                                                   ▼
                                       scaling agent: no action for a VNF with a firing alert
```

By the end of this phase you have:

- A `PrometheusRule` with four data-quality alerts (`infra/helm/iot-vnf-platform/files/data-quality-rules.yaml`)
- Alerts visible in the Prometheus UI and queryable as the metric `ALERTS`
- A live test: one VNF stopped, the alert fires, and clears when the VNF is back

---

## Background

### Why it is needed

- Online learning and scaling agents act on live Prometheus data. If a VNF's
  data stops or has gaps, an agent can scale on missing or frozen values.
- dbt tests (Phase 5) check the copy in Databricks, up to 6 hours later: too
  late for live decisions.
- Prometheus stores only the measurement catalog (Phase 3), and the chart's
  default rules are off; without these rules there are no alerts at all.

### Why rules in Prometheus

- The check runs where the data is: Prometheus has every value and sees a
  problem within seconds.
- Alerting rules are Prometheus's own mechanism; nothing new is installed.
- The rules check what an agent needs: is the data there, and does it move.

### What Prometheus does with a missing scrape

When a scrape fails, Prometheus does not keep the last value: the series
become stale and disappear from queries, and `up` becomes 0. "Old data"
therefore shows up as a target that is down or a VNF that is missing, not as
an old timestamp. Data that still arrives but does not change (a VNF that
processes nothing) is caught by `VNFNoTraffic`.

---

## The rules

Group `data-quality`, evaluated every 5 s (`interval: 5s`; the global
default is 15 s). `for` is how long the condition must hold before the alert
fires, so a single late scrape does not raise one.

| Alert | Condition | for | Means |
|-------|-----------|-----|-------|
| `ScrapeTargetDown` | `up == 0` | 5 s | a target (a VNF worker process, the IoT server, cAdvisor, ...) cannot be scraped |
| `VNFMissing` | fewer VNFs have `vnf_messages_processed_total` than there are VNF Deployments (6 with both chains) | 5 s | a whole VNF reports nothing |
| `VNFNoTraffic` | a VNF's message rate over 10 s is 0 | 10 s | the VNF reports, but processes no messages |
| `ScrapeSlow` | a 1 s scrape takes more than 0.8 s | 10 s | the next scrapes are late or lost |

The VNF rules use `label_replace(..., "(.+)-w[0-9]+")` to sum the 4 worker
processes of each VNF, as the dashboards and the export do.

All alerts have `severity: warning`. There are no notifications:
Alertmanager is off.

### Checked before deployment

The rules were checked with `promtool check rules` and tested with
`promtool test rules` (Prometheus 3.5.0) on made-up data: six VNFs with two
workers each; after 30 s one VNF stops processing, one disappears, one
target goes down and one cAdvisor scrape takes 0.95 s. At 20 s no alert
fires; at 60 s exactly the four expected alerts fire, and a 0.95 s scrape of
a 30 s job (kube-state-metrics) does not.

---

## How agents use it

Before acting on a VNF, an agent asks Prometheus for firing alerts:

```promql
ALERTS{alertstate="firing", alertname=~"VNFMissing|VNFNoTraffic|ScrapeTargetDown|ScrapeSlow"}
```

If one fires for that VNF, or `VNFMissing` fires at all, the agent keeps the
current setting and does not scale until the alert clears. A controller that
does not act on data it cannot trust is part of the agent design (later
work).

---

## Deploy

ArgoCD deploys `develop`, so the rules apply after the branch is merged:

```bash
git checkout develop && git pull && git merge phase/6-data-quality && git push
```

Check that Prometheus loaded them:

```bash
curl -s localhost:9090/api/v1/rules | jq -r '.data.groups[] | select(.name=="data-quality") | .rules[] | "\(.name) \(.health) \(.state)"'
```

Each line should read `<alert> ok inactive`.

---

## Live test

ArgoCD restores a scaled-down deployment within seconds, so its automatic
sync is paused during the test:

```bash
kubectl -n argocd patch application iot-vnf-platform --type merge -p '{"spec":{"syncPolicy":{"automated":null}}}'
kubectl -n vnf scale deploy nat --replicas=0
```

After about 20 s:

```bash
curl -s 'localhost:9090/api/v1/query' --data-urlencode 'query=ALERTS{alertstate="firing"}' \
  | jq -r '.data.result[] | "\(.metric.alertname) \(.metric.vnf // "") \(.metric.instance // "")"'
```

Expected: `VNFMissing` (5 of 6 VNFs). The NAT pod's targets disappear from
service discovery, so `ScrapeTargetDown` does not fire for them.

Bring the NAT back and turn automatic sync on again (ArgoCD restores 1 replica):

```bash
kubectl -n argocd patch application iot-vnf-platform --type merge -p '{"spec":{"syncPolicy":{"automated":{"prune":true,"selfHeal":true}}}}'
kubectl -n vnf rollout status deploy nat
```

After about 30 s the query above prints nothing.

Result (2026-12-19): with the NAT at 0 replicas, `VNFMissing` fired and no
other alert; after ArgoCD restored the NAT, no alert was firing.

## Files

| File | Purpose |
|------|---------|
| `infra/helm/iot-vnf-platform/files/data-quality-rules.yaml` | the four rules |
| `docs/phases/phase-6-data-quality.md` | this document |
