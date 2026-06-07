# KEDA autoscaling demo

Watch consumer pods scale **up** as Kafka lag grows under load, then scale back
**down** as the backlog drains — driven by [KEDA](https://keda.sh) using Kafka
**consumer lag** as the trigger.

```
 load job ──HTTP──▶ item-store-app (REST) ──publish──▶ Kafka (host)
                          ▲                                  │
                          │ scales replicas                  │ lag
                       KEDA ◀── reads consumer-group lag ─────┘
```

The app's consumer is deliberately slowed (`APP_PROCESSING_DELAY_MS=200`) so a
burst of events creates lag faster than one replica can drain — which is exactly
what makes KEDA add replicas.

## Prerequisites

- **Colima with Kubernetes:** `colima start --kubernetes --cpu 4 --memory 8`
- **kubectl** and **helm:** `brew install kubectl helm`
- The **host Kafka** running via docker-compose (from the project root):
  `docker-compose up -d kafka`

## 1. Point the cluster at your host Kafka

Pods reach the broker over its EXTERNAL listener, advertised on your machine's IP.
Find your LAN IP and tell the broker to advertise it:

```bash
export KAFKA_HOST_IP=$(ipconfig getifaddr en0)   # e.g. 192.168.1.50
echo "$KAFKA_HOST_IP"
docker-compose up -d kafka                        # re-create with the new advertised listener
```

Then bake that IP into the manifests:

```bash
sed -i '' "s/REPLACE_WITH_HOST_IP/$KAFKA_HOST_IP/g" k8s/app-deployment.yaml k8s/keda-scaledobject.yaml
```

## 2. Install KEDA

```bash
helm repo add kedacore https://kedacore.github.io/charts && helm repo update
helm install keda kedacore/keda --namespace keda --create-namespace
kubectl get pods -n keda    # wait until all are Running
```

## 3. Build the app image into the cluster

Colima's Kubernetes (k3s) reads images from the `k8s.io` containerd namespace,
so build the jar then build the image straight into that namespace:

```bash
mvn -q clean package -DskipTests
colima nerdctl -- -n k8s.io build -t item-store-app:dev .
```

## 4. Deploy

```bash
kubectl apply -f k8s/app-deployment.yaml
kubectl rollout status deploy/item-store-app
kubectl apply -f k8s/keda-scaledobject.yaml
```

## 5. Watch it scale

In one terminal, watch the autoscaler and pods:

```bash
watch -n 2 'kubectl get scaledobject,hpa,pods'
```

In another, generate the burst:

```bash
kubectl delete job item-store-load --ignore-not-found
kubectl apply -f k8s/load-job.yaml
kubectl logs -f job/item-store-load
```

Within ~30–60s you'll see lag build, KEDA's HPA raise the replica count toward
**12**, and the pod list grow. When the backlog drains, after the cooldown
(60s) it scales back to **1**.

Check lag directly any time:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group item-store-processor
```

## How the scaling math works

KEDA targets `lagThreshold` (50) records of lag **per replica**. So total lag of
~600 wants ~12 replicas, capped by `maxReplicaCount: 12` — which also matches the
topic's 12 partitions (more replicas than partitions wouldn't help, since each
partition is consumed by at most one instance in the group).

## Tuning knobs

- **More dramatic scaling:** raise `APP_PROCESSING_DELAY_MS` (slower consumer) or
  `TOTAL` in `load-job.yaml` (bigger burst), or lower `lagThreshold`.
- **Faster reactions:** lower `pollingInterval` / `cooldownPeriod` in the ScaledObject.

## Cleanup

```bash
kubectl delete -f k8s/load-job.yaml --ignore-not-found
kubectl delete -f k8s/keda-scaledobject.yaml -f k8s/app-deployment.yaml
helm uninstall keda -n keda
```

## Troubleshooting

- **Pods can't reach Kafka / `bootstrap broker disconnected`:** confirm
  `KAFKA_HOST_IP` is your real LAN IP (not 127.0.0.1), the broker was re-created
  after setting it, and port 9094 is reachable: `nc -vz $KAFKA_HOST_IP 9094`.
- **`ImagePullBackOff`:** the image wasn't built into the `k8s.io` namespace —
  re-run the `colima nerdctl -- -n k8s.io build` step; keep `imagePullPolicy: IfNotPresent`.
- **No scaling:** `kubectl describe scaledobject item-store-consumer` and check
  the KEDA operator logs: `kubectl logs -n keda -l app=keda-operator`.
