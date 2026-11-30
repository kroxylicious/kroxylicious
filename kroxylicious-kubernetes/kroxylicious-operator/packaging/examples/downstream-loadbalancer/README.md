# Downstream LoadBalancer Example

This example illustrates a Kroxylicious proxy exposing a backend Kafka cluster via a **LoadBalancer** service, with TLS between the client and the proxy.

This is a minimal example that demonstrates:
- Proxy deployment with LoadBalancer network exposure
- TLS termination on the downstream connection (client to proxy)
- A single backend Kafka cluster (provided by [Strimzi](https://strimzi.io/))
- Self-signed certificate management via [cert-manager](https://cert-manager.io/)

## Prerequisites

Before applying this example, you must have:

1. **kubectl** installed and configured
2. **cert-manager** deployed in your cluster:
   ```shell
   kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.17.2/cert-manager.yaml
   kubectl wait deployment/cert-manager-webhook --for=condition=Available=True --timeout=300s -n cert-manager
   ```
3. **Strimzi** deployed and watching the `kafka` namespace:
   ```shell
   kubectl create namespace kafka
   kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
   ```
   See [Strimzi Quickstart](https://strimzi.io/quickstarts/) for more details.

4. **Kroxylicious Operator** deployed directly from manifests (not via OLM):
   - Download the operator manifests from the [latest release](https://github.com/kroxylicious/kroxylicious/releases)
   - Apply with: `kubectl apply -f kroxylicious-operator-manifests.yaml`

## Applying the Example

1. Navigate to this directory:
   ```shell
   cd kroxylicious-kubernetes/kroxylicious-operator/packaging/examples/downstream-lb
   ```

2. Apply all manifests:
   ```shell
   kubectl apply -f .
   ```

3. Wait for the LoadBalancer service to be assigned an external IP/hostname:
   ```shell
   kubectl wait --for=condition=Ready kafkaproxy/simple -n my-proxy --timeout=600s
   ```

   Monitor the LoadBalancer service:
   ```shell
   kubectl get service load-balancer -n my-proxy --watch
   ```

## Configuring DNS (nip.io)

Once the LoadBalancer service has been assigned an external IP, you need to update the certificates and ingress configuration to use that IP with the nip.io DNS service.

### For Minikube Users

If running on Minikube, the LoadBalancer service will not automatically be assigned an external IP. You must run `minikube tunnel` in a separate terminal to provide IP assignment:

```shell
minikube tunnel
# Keep this running in a separate terminal
```

Once `minikube tunnel` is running, the LoadBalancer service will be assigned the tunnel IP.

### Getting the IP Address

Extract the IP address from the LoadBalancer service:

```shell
# For cloud environments (AWS, GCP, Azure):
LB_HOSTNAME=$(kubectl get service load-balancer -n my-proxy -o jsonpath='{.status.loadBalancer.ingress[0].hostname}')
IP=$(dig +short ${LB_HOSTNAME} | head -1)

# For Minikube or environments providing IPs directly:
IP=$(kubectl get service load-balancer -n my-proxy -o jsonpath='{.status.loadBalancer.ingress[0].ip}')

echo "LoadBalancer IP: ${IP}"
```

### Updating DNS Names

Once you have the IP, update the nip.io addresses in the manifests:

```shell
# Update the certificate and ingress with the LoadBalancer IP
sed -Ei "s/([0-9]{1,3}\.){3}[0-9]{1,3}\.nip\.io/${IP}.nip.io/g" \
  05.Certificate.server-certificate.yaml \
  02.KafkaProxyIngress-load-balancer.yaml

# Apply the updated manifests
kubectl apply -f 05.Certificate.server-certificate.yaml
kubectl apply -f 02.KafkaProxyIngress-load-balancer.yaml

# Wait for the VirtualKafkaCluster to be reconciled
kubectl wait --for=condition=Ready virtualkafkacluster/my-cluster -n my-proxy --timeout=300s
```

## Testing the Setup

Once everything is deployed and configured, you can test connectivity to the proxy:

```shell
# Get the LoadBalancer IP again
IP=$(kubectl get service load-balancer -n my-proxy -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
BOOTSTRAP="my-cluster.${IP}.nip.io:9083"

# Extract the CA certificate from the proxy's secret
CA=$(kubectl get secret -n my-proxy server-certificate -o json | jq -r ".data.\"ca.crt\" | @base64d")

# Produce a message
echo "Hello from Kroxylicious!" | kafka-console-producer.sh \
  --bootstrap-server ${BOOTSTRAP} \
  --topic my-topic \
  --producer-property ssl.truststore.type=PEM \
  --producer-property security.protocol=SSL \
  --producer-property ssl.truststore.certificates="${CA}"

# Consume messages
kafka-console-consumer.sh \
  --bootstrap-server ${BOOTSTRAP} \
  --topic my-topic \
  --from-beginning \
  --consumer-property ssl.truststore.type=PEM \
  --consumer-property security.protocol=SSL \
  --consumer-property ssl.truststore.certificates="${CA}"
```

## Architecture

This example deploys:

1. **Backend Kafka Cluster**: A single-node Kafka cluster managed by Strimzi in the `kafka` namespace
2. **Kroxylicious Proxy**: A proxy deployment in the `my-proxy` namespace
3. **LoadBalancer Service**: Exposes the proxy to external clients with an assigned IP
4. **VirtualKafkaCluster**: Maps the proxy ingress to the backend Kafka cluster with TLS
5. **Self-signed Certificate**: Generated by cert-manager for downstream TLS

The client connects to the LoadBalancer IP address (via nip.io DNS), and the proxy forwards traffic to the backend Kafka cluster.

## Cleanup

To remove all resources created by this example:

```shell
kubectl delete namespace my-proxy kafka
```

This will delete all resources in both namespaces, including the proxy, ingress, and backend Kafka cluster.
