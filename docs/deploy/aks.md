# Deploy on Azure (AKS)

The platform on a small Azure Kubernetes Service cluster, with the same Helm chart
as on NREC. Tested with an Azure for Students subscription (6 vCPU per region).

| | NREC | This AKS setup |
|---|---|---|
| Nodes | 9 (one per VNF, see the chart README) | 2 × Standard_E2as_v4 (2 vCPU, 16 GiB, not burstable) |
| Kubernetes | 1.31 | 1.36 |
| Placement | one VNF per node (`values-nrec.yaml`) | Kubernetes places every pod (`values-small.yaml`) |
| Traffic | 1000 devices per gateway | 100 devices per gateway |
| VNF limits | as in `values.yaml` | the same |

## 1. Choose region and VM size

Your subscription decides which regions and VM sizes you can use. Check before you start:

```bash
# regions allowed by a policy (student subscriptions have one)
az policy assignment list --query "[].{name:displayName, regions:parameters.listOfAllowedLocations.value}" -o json
# vCPU limit per VM family in a region (each family has its own limit)
az vm list-usage --location belgiumcentral -o tsv --query "[].[name.localizedValue, limit]" | grep -i -E "regional|family" | awk -F'\t' '$2 > 0'
# is the size offered there? (empty restrictions column = yes)
az vm list-skus --location belgiumcentral --size Standard_E2as_v4 -o table
```

The size must be offered in the region **and** have family quota. Avoid:
- burstable sizes (B-series): when their CPU credits run out, Azure holds them at a
  base level (40 % for B2s_v2), which adds throttling that is not the VNFs' own;
- ARM sizes (a `p` in the name, e.g. D2ps_v5): the images are built for amd64 only.

## 2. Create the cluster

In [Azure Cloud Shell](https://shell.azure.com) (Bash), which has az, kubectl, helm, git,
jq and python3:

```bash
az group create --name iot-vnf --location belgiumcentral
az aks create --resource-group iot-vnf --name iot-vnf --location belgiumcentral \
  --kubernetes-version 1.36.6 --tier free \
  --node-count 2 --node-vm-size Standard_E2as_v4 \
  --generate-ssh-keys
az aks get-credentials --resource-group iot-vnf --name iot-vnf
kubectl get nodes
```

Pick a version from `az aks get-versions --location belgiumcentral -o table` within
Strimzi 1.3.1's tested range (Kubernetes 1.32–1.37).

## 3. Install the platform

`ci/kind/install.sh` with `SKIP_KIND=1` installs everything on the current cluster:
Strimzi, kube-prometheus-stack, the secrets and the chart.

```bash
git clone https://github.com/mld-rafiee/iot-vnf-platform.git
cd iot-vnf-platform
SKIP_KIND=1 SIM_DEVICES=100 \
  EXTRA_VALUES="-f infra/helm/iot-vnf-platform/values-small.yaml" \
  ci/kind/install.sh
ci/kind/check.sh
```

`check.sh` passes when every pod is ready, both Kafka egress topics grow, and Prometheus
receives traffic measurements from all 6 VNFs.

Without `NNE_CSV`, the simulator uses a synthetic upload trace (see `install.sh`). With
access to the NNE dataset, add `NNE_CSV=path/to/node_950_C.csv`.

The CronJob `databricks-push` needs the Secret `databricks` (Phase 5); without it its
pods fail and the rest of the platform is not affected.

## 4. Look at it

```bash
kubectl -n monitoring get secret grafana-admin -o jsonpath='{.data.admin-password}' | base64 -d; echo
kubectl -n monitoring port-forward svc/kube-prometheus-stack-grafana 3000:80
```

In Cloud Shell, open port 3000 with the "Web preview" button; user `admin`.

## 5. Stop paying

```bash
az aks stop --resource-group iot-vnf --name iot-vnf     # VMs off; disks are still billed
az aks start --resource-group iot-vnf --name iot-vnf
az group delete --name iot-vnf --yes                     # removes everything
```
