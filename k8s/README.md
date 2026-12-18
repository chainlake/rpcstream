# Kubernetes: Two ingestion routes

Production deployments usually run both routes side by side against the same
eRPC gateway:

| Example | Workload | Sink | Purpose |
| --- | --- | --- | --- |
| `realtime-ingestion-kafka/` | Deployment | Kafka topics (Avro + schema registry) | Follow chain head continuously |
| `batch-ingestion-s3/` | Job + PVC | Parquet + Snappy on S3-compatible storage | Bounded backfill ranges with crash-safe micro-batches |

Both examples use Ethereum mainnet as the chain. Edit the ConfigMaps to target
another chain or entity set.

## Files

```text
k8s/
├── namespace.yaml
├── realtime-ingestion-kafka/
│   ├── configmap.yaml
│   └── deployment.yaml
├── batch-ingestion-s3/
│   ├── configmap.yaml
│   ├── pvc.yaml
│   └── job.yaml
├── kafka-ca-secret_template.yaml
├── kafka-credentials_template.yaml
├── s3-credentials_template.yaml
└── otel-collector.yaml
```

## Build the image

```bash
docker build -t rpcstream:latest .
```

Push/tag the image for your cluster and update the `image:` fields if needed.

## Apply shared namespace

```bash
kubectl apply -f k8s/namespace.yaml
```

## Realtime Kafka route

Create secrets (see templates in `k8s/`):

```bash
kubectl create secret generic kafka-credentials -n ingestion \
  --from-literal=KAFKA_USERNAME=<username> \
  --from-literal=KAFKA_PASSWORD=<password> \
  --from-literal=KAFKA_BOOTSTRAP_SERVERS=<bootstrap-servers> \
  --from-literal=KAFKA_SCHEMA_REGISTRY=<schema-registry-url>

kubectl create secret generic kafka-ca-secret -n ingestion \
  --from-file=ca.pem=/path/to/ca.pem
```

Apply:

```bash
kubectl apply -f k8s/realtime-ingestion-kafka/configmap.yaml
kubectl apply -f k8s/realtime-ingestion-kafka/deployment.yaml
kubectl -n ingestion rollout status deploy/realtime-ingestion-kafka
```

The realtime deployment keeps its watermark in Kafka topics, has no local
checkpoint PVC, and uses `/healthz` + `/readyz` probes plus
`terminationGracePeriodSeconds: 300` so SIGTERM can flush the final checkpoint.

## Batch S3 route

Create S3 secrets, then apply PVC + ConfigMap + Job:

```bash
kubectl create secret generic batch-ingestion-s3 -n ingestion \
  --from-literal=S3_ACCESS_KEY=<access-key> \
  --from-literal=S3_SECRET_KEY=<secret-key>

kubectl apply -f k8s/batch-ingestion-s3/pvc.yaml
kubectl apply -f k8s/batch-ingestion-s3/configmap.yaml
kubectl apply -f k8s/batch-ingestion-s3/job.yaml
```

Edit `pipeline.from` / `pipeline.to` in
`k8s/batch-ingestion-s3/configmap.yaml` (or pass `--from N --to M` in the Job
args) for each backfill window. Re-running the same range overwrites the same
`part-<first>-<last>.parquet` objects and resumes from the checkpoint on the
PVC, so reruns and interrupted Jobs are safe. Temporary Parquet files stay
under `/app/data/batch/staging` on the PVC; S3 only receives final Parquet
files and `_checkpoint/checkpoint.json`.

## How the two routes coexist

- They share the same eRPC service but have independent state:
  - realtime Kafka checkpoints live in Kafka topics;
  - batch S3 checkpoints/journal/staging live in the `batch-ingestion-s3-data`
    PVC at `/app/data/batch/...` and the S3 prefix `raw/...`.
- Both can be applied and run at the same time; neither Deployment/Job shares a
  checkpoint path.
- `SINK_TYPE` env is intentionally not set in the manifests so each ConfigMap
  controls its own sink. If you set it in the future, remember it overrides the
  ConfigMap `sink:` value.
