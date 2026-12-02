# Downstream LoadBalancer Example

This example illustrates a Kroxylicious proxy exposing a backend Kafka cluster via a **LoadBalancer** service, with TLS between the client and the proxy.

This is a minimal example that demonstrates:
- Proxy deployment with LoadBalancer network exposure
- TLS termination on the downstream connection (client to proxy)
- A single backend Kafka cluster (provided by [Strimzi](https://strimzi.io/))
- Self-signed certificate (provided by [cert-manager](https://cert-manager.io/))

### A note on DNS (nip.io)

Kafka clients need a distinct resolvable address per broker plus bootstrap. Rather than requiring real DNS records, this example uses [nip.io](https://nip.io/), which resolves any `<anything>.<ip>.nip.io` to `<ip>` for free. Since the `LoadBalancer` IP isn't known until Kubernetes assigns it, the manifests are applied first, then the certificate and ingress are patched with the real IP (see [Configuring DNS (nip.io)](#configuring-dns-nipio)).

## Prerequisites

Before applying this example, you must have:

1. **kubectl** installed and configured
2. **yq** (v4, [mikefarah/yq](https://github.com/mikefarah/yq)) installed
3. **Apache Kafka CLI tools** (`kafka-console-producer.sh`, `kafka-console-consumer.sh`) installed, for the [Testing the Setup](#testing-the-setup) step
4. **cert-manager** deployed:
   ```shell
   kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.17.2/cert-manager.yaml
   kubectl wait deployment/cert-manager-webhook --for=condition=Available=True --timeout=300s -n cert-manager
   ```
5. **Strimzi** deployed and watching the `kafka` namespace:
   ```shell
   kubectl create namespace kafka
   kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
   kubectl wait deployment/strimzi-cluster-operator --for=condition=Available=True --timeout=300s -n kafka
   ```
   See [Strimzi Quickstart](https://strimzi.io/quickstarts/) for more details.

6. **Kroxylicious Operator** deployed (replacing `version` with a release number)
   ```shell
   kubectl apply -f https://github.com/kroxylicious/kroxylicious/releases/download/v<version>/kroxylicious-operator-<version>-install.yaml
   kubectl wait deployment/kroxylicious-operator --for=condition=Available=True --timeout=300s -n kroxylicious-operator
   ```

## Applying the Example

1. Navigate to this directory:
   ```shell
   cd ./downstream-tls-loadbalancer
   ```

2. Apply all manifests:
   ```shell
   kubectl apply -f .
   ```

3. Wait for the Kafka cluster to become ready:
   ```shell
   kubectl wait --for=condition=Ready kafka/my-cluster -n kafka --timeout=300s
   ```

4. Wait for the proxy instance  to become ready:
   ```shell
   kubectl wait --for=condition=Ready kafkaproxy/simple -n my-proxy --timeout=600s
   ```

   Wait for the LoadBalancer service to be assigned an external IP/hostname:
   ```shell
   kubectl wait --for=jsonpath='{.status.loadBalancer.ingress}' service/load-balancer -n my-proxy --timeout=300s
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
# Update the certificate with the LoadBalancer IP
IP=${IP} yq e -i '
  .spec.commonName = "my-cluster." + env(IP) + ".nip.io" |
  .spec.dnsNames[0] = "*." + env(IP) + ".nip.io" |
  .spec.dnsNames[1] = "*.my-cluster." + env(IP) + ".nip.io"
' 05.Certificate.server-certificate.yaml

# Update the ingress with the LoadBalancer IP
IP=${IP} yq e -i '
  .spec.loadBalancer.bootstrapAddress = "$(virtualClusterName)." + env(IP) + ".nip.io" |
  .spec.loadBalancer.advertisedBrokerAddressPattern = "broker-$(nodeId).$(virtualClusterName)." + env(IP) + ".nip.io"
' 02.KafkaProxyIngress-load-balancer.yaml

# Apply the updated manifests
kubectl apply -f 05.Certificate.server-certificate.yaml
kubectl apply -f 02.KafkaProxyIngress-load-balancer.yaml

# Wait for the proxy to pick up the new certificate and ingress configuration
kubectl wait --for=condition=Ready kafkaproxy/simple -n my-proxy --timeout=600s
```

## Testing the Setup

Once everything is deployed and configured, you can test connectivity to the proxy:

```shell
# Reuse the ${IP} set earlier in "Updating DNS Names" -- the certificate and ingress
# were pinned to that specific address, and a fresh lookup could return a different
# IP if your LoadBalancer's DNS round-robins across several.
BOOTSTRAP="my-cluster.${IP}.nip.io:9083"

# Extract the CA certificate from the proxy's secret
CA=$(kubectl get secret -n my-proxy server-certificate -o json | jq -r ".data.\"ca.crt\" | @base64d")

# Produce a message
echo "Hello from Kroxylicious!" | kafka-console-producer.sh \
  --bootstrap-server ${BOOTSTRAP} \
  --topic my-topic \
  --command-property ssl.truststore.type=PEM \
  --command-property security.protocol=SSL \
  --command-property ssl.truststore.certificates="${CA}"

# Consume messages
kafka-console-consumer.sh \
  --bootstrap-server ${BOOTSTRAP} \
  --topic my-topic \
  --from-beginning \
  --command-property ssl.truststore.type=PEM \
  --command-property security.protocol=SSL \
  --command-property ssl.truststore.certificates="${CA}"
```

## Cleanup

### Removing the Example

To remove all resources created by this example:

```shell
kubectl delete -f .
```

This will delete all resources applied in the [Applying the Example](#applying-the-example) step, including the `my-proxy` namespace, proxy, ingress, and backend Kafka cluster.

### Removing the Prerequisites

To also remove the cluster-wide prerequisites installed earlier, reverse each step:

```shell
# Kroxylicious Operator
kubectl delete -f https://github.com/kroxylicious/kroxylicious/releases/download/v<version>/kroxylicious-operator-<version>-install.yaml

# Strimzi
kubectl delete -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
kubectl delete namespace kafka

# cert-manager
kubectl delete -f https://github.com/cert-manager/cert-manager/releases/download/v1.17.2/cert-manager.yaml
```
