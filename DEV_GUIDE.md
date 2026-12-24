# Development Guide for Kroxylicious

This document gives a detailed breakdown of the various build processes and options for building the Kroxylicious from source.

## Build status
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=kroxylicious_kroxylicious&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=kroxylicious_kroxylicious) [![Coverage](https://sonarcloud.io/api/project_badges/measure?project=kroxylicious_kroxylicious&metric=coverage)](https://sonarcloud.io/summary/new_code?id=kroxylicious_kroxylicious)

## Build Prerequisites

- [JDK](https://openjdk.org/projects/jdk/21/) (version 21 and above) - JDK
- [`mvn`](https://maven.apache.org/index.html) (version 3.9.2 and above) - [Apache Maven®](https://maven.apache.org)
- [`docker`](https://docs.docker.com/install/) or [`podman`](https://podman.io/docs/installation) - Docker or Podman

> :warning: **If you are using Podman please see [these notes](#running-integration-tests-on-podman) below**

If you are developing the **Kroxylicious Operator**, you'll need a Kubernetes environment. [minikube](https://minikube.sigs.k8s.io/docs/) is sufficient).

A few optional operator features target OpenShift. If developing these features [Red Hat OpenShift Local](https://developers.redhat.com/products/openshift-local) is sufficient.

## Build

JDK version 21 or newer, and [Apache Maven®](https://maven.apache.org) are required for building this project.

Kroxylicious targets language level 21. Kroxylicious is tested on Java 21 and Java 25.

Build the project like this:

```shell
mvn clean verify
```

The running of the tests can be controlled with the following Maven properties:

| property                  | description                                                                                                                                                                                                               |
|---------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `-DskipUTs=true`          | skip unit tests                                                                                                                                                                                                           |
| `-DskipKTs=true`          | skip container image tests                                                                                                                                                                                                |
| `-DskipITs=true`          | skip integration tests                                                                                                                                                                                                    |
| `-DskipSTs=true`          | skip system tests                                                                                                                                                                                                         |
| `-DskipDTs=true`          | skip documentation tests                                                                                                                                                                                                  |
| `-DskipTests=true`        | skip all tests                                                                                                                                                                                                            |
| `-DfailOnWarnings`        | fail on javac warnings (ignored if `-Dquick`, see below)                                                                                                                                                                  |
| `-Derrorprone.skip=true`  | Disable ErrorProne static analysis. **Semantics:** Setting this property (even to `false`) disables the `errorprone-jdk-compatible` profile, which activates when the property is undefined (`<name>!errorprone.skip</name>`). To enable ErrorProne, omit this property entirely. |
| `-Pdebug`                 | enables logging so you can see what the Kafka clients, Proxy and in VM brokers are up to.                                                                                                                                 |

The build behavior can be controlled with the following Maven profiles:

### Module group profiles

All modules are declared in named group profiles. `build-the-world` activates automatically when
the `targeted-build` property is absent, so a plain `mvn verify` builds everything. IDEs pick this up
without any extra configuration. For isolated builds, pass `-Dtargeted-build` and name the group(s) you want:

```shell
mvn -Dtargeted-build -Pproxy-core verify              # proxy modules only
mvn -Dtargeted-build -Pkubernetes-management verify   # kubernetes modules only
```

| profile                  | modules included                                                                                        |
|--------------------------|---------------------------------------------------------------------------------------------------------|
| `build-the-world`        | All groups — activated when `targeted-build` property is absent. Pass `-Dtargeted-build` to exclude it.          |
| `proxy-core`             | `kroxylicious-annotations`, `kroxylicious-krpc-plugin`, `kroxylicious-kafka-message-tools`, `kroxylicious-bom`, `kroxylicious-api`, `kroxylicious-integration-test-support`, `kroxylicious-runtime`, `kroxylicious-app` |
| `runtime-plugins`        | KMS, filters, authorizer, and their test-support modules                                                |
| `supplementary`          | `kroxylicious-docs`, `kroxylicious-openmessaging-benchmarks`                                            |
| `kubernetes-management`  | All modules under `kroxylicious-kubernetes/`                                                            |

### Functional profiles

| profile                                                 | description                                                                                                                                                                                                     |
|---------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `-Pqa` (active by default)                              | Runs quality assurance checks: dependency analysis, code formatting, import sorting, license headers, checkstyle, spotbugs, japicmp API compatibility, and enforcer rules. Use `-P '!qa'` to disable.           |
| `-Pci`                                                  | CI-specific configuration: validates formatting instead of applying it, runs jacoco code coverage, switches license plugin to check mode instead of format mode.                                                |
| `-Pdist`                                                | Creates distribution artifacts including tarball, container images. Required for building deployable packages.                                                                                                  |
| `quick`                                                 | Fast build mode: skips all tests, QA checks, javadoc, and documentation. Activated by setting the `quick` property. e.g. `-Dquick`. Excludes integration/system test modules from reactor.                      |
| `-Psystemtest`                                          | Enables system test module and skips all other test types. Use with `-Pdist` to run Kubernetes-based system tests.                                                                                              |
| `-P-withAdditionalFilters`                              | Excludes Kroxylicious-maintained filter implementations from the distribution. Only use with `-Pdist`.                                                                                                          |
| `errorprone-jdk-compatible` (auto-activated on JDK 17+) | Runs Error Prone static analysis during compilation to detect bug patterns. Adds ~15-30% to compilation time. Disable with `-Derrorprone.skip=true` for faster builds (see property table above for semantics). |

The kafka environment used by the integrations tests can be _defaulted_ with these two environment variables.

| env var                       | default | description                                                                                                                             |
|-------------------------------|---------|-----------------------------------------------------------------------------------------------------------------------------------------|
| `TEST_CLUSTER_EXECUTION_MODE` | `IN_VM` | `IN_VM` or `CONTAINER`. if `IN_VM`, kafka will be run same virtual machines as the integration test. Otherwise containers will be used. |
| `TEST_CLUSTER_KRAFT_MODE`     | `true`  | if true, kafka will be run in kraft mode.                                                                                               |

When the integration-tests are run in `CONTAINER` mode, the kafka/zookeeper logs are written to a location specified by
the `container.logs.dir`  system property. When run through Maven this is defaulted to `integrationtests/target/container-logs`.

Pass the `-Dquick` option to skip all tests and non-essential plug-ins and create the output artifact as quickly as possible:

```shell
mvn clean package -Dquick
```

Run the following command to format the source code and organize the imports as per the project's conventions:

```shell
mvn process-sources
```

Build with the `dist` profile to create distribution artefacts (see [kroxylicious-app](kroxylicious-app)).
The distribution includes the Kroxylicious-maintained Filter implementations (located under [kroxylicious-additional-filters](./kroxylicious-additional-filters)).

```shell
mvn clean package -Pdist -Dquick
```

It is possible to omit the Kroxylicious-maintained Filter implementations by disabling the `withAdditionalFilters` profile.

```shell
mvn clean package -Pdist -Dquick -P-withAdditionalFilters
```

Run the following to add missing license headers e.g. when adding new source files:

```shell
mvn license:format
```

### Using SNAPSHOT Artifacts

Every push to `main` and `release/*` branches publishes SNAPSHOT artifacts to the [Central Portal snapshot repository](https://central.sonatype.com/repository/maven-snapshots/).
This lets you test against unreleased changes without building Kroxylicious from source.

> **Warning:** SNAPSHOT artifacts carry no compatibility guarantees.
> Unreleased APIs may change or be removed between snapshots without notice.
> Do not use SNAPSHOTs in production.

To pull SNAPSHOT Kroxylicious dependencies into a Maven project, add the snapshot repository to your `pom.xml`:

```xml
<repositories>
  <repository>
    <id>central-snapshots</id>
    <url>https://central.sonatype.com/repository/maven-snapshots/</url>
    <snapshots>
      <enabled>true</enabled>
    </snapshots>
  </repository>
</repositories>
```

For Gradle (Kotlin DSL):

```kotlin
repositories {
    maven {
        url = uri("https://central.sonatype.com/repository/maven-snapshots/")
        mavenContent {
            snapshotsOnly()
        }
    }
}
```

Then depend on the SNAPSHOT version of any Kroxylicious artifact, for example:

```xml
<dependency>
  <groupId>io.kroxylicious</groupId>
  <artifactId>kroxylicious-api</artifactId>
  <version><!-- e.g. 0.24.0-SNAPSHOT --></version>
</dependency>
```

The current SNAPSHOT version is the `version` field in the root `pom.xml` of this repository.

### Formatting the Code
No one likes to argue about code formatting in pull requests, as project we take the stance that if we can't automate the formatting we are not going to argue about it either. Having said that we don't want a mishmash of conflicting styles! So we attack this from multiple angles.

1. Shared Code formatter settings. Included in the repo are code formatter settings for `Eclipse`, `InjtellJ` and `.editorconfig`.
2. The Continuous Integration (CI) job building Pull Requests will fail if there is formatting which doesn't pass our agreed conventions
3. We apply [Checkstyle](https://checkstyle.org/) validation to the project as well. You can find our [agreed ruleset](etc/checkstyle-custom_checks.xml) in the `etc` folder. We bind checkstyle to the `verify` phase of the build so `mvn clean verify` will validate the code is acceptable. 
4. We also employ [impsort-maven-plugin](https://code.revelc.net/impsort-maven-plugin/) to keep import order consistent which will re-order imports as part of the maven build.
5. We also have [formatter-maven-plugin](https://code.revelc.net/formatter-maven-plugin/) which will apply the project code style rules, this is driven from the Eclipse code formatter, as part of the maven build cycle.

### Logging Conventions

See [.claude/rules/logging.md](.claude/rules/logging.md) for our logging conventions.

## Run

Build with the `dist` profile as shown above, then execute this:

```shell
kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh --config ${path_to_kroxylicious_config}
```

Or, to run with your own class path, run this instead:

```shell
KROXYLICIOUS_CLASSPATH="${additional_classpath_entries}" kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh --config ${path_to_kroxylicious_config}
```

for example:

```shell
KROXYLICIOUS_CLASSPATH="/path/to/any.jar:/path/to/libs/dir/*" kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh --config kroxylicious-app/example-proxy-config.yaml
```

### Debugging
Build with the `dist` profile as shown above.

To start in debug mode, listening on port `5005`:
```
JAVA_ENABLE_DEBUG=true kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh -c kroxylicious-app/example-proxy-config.yaml
```
To suspend until debugger attaches:
```
JAVA_ENABLE_DEBUG=true JAVA_DEBUG_SUSPEND=true  kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh -c kroxylicious-app/example-proxy-config.yaml
```
To change the debug port
```
JAVA_ENABLE_DEBUG=true JAVA_DEBUG_PORT=1234  kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh -c kroxylicious-app/example-proxy-config.yaml
```
To change the root logger level
```
KROXYLICIOUS_ROOT_LOG_LEVEL=DEBUG kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/bin/kroxylicious-start.sh -c kroxylicious-app/example-proxy-config.yaml
```
To customise the log4j2 config file edit:
```
vim kroxylicious-app/target/kroxylicious-app-*-bin/kroxylicious-app-*/config/log4j2.yaml
```
Low level network and frame logging is turned off by default for better performance. In case you want to debug, logging should be turned on in the `example-proxy-config.yaml` file:
```yaml
  logNetwork: true
  logFrames: true
```

## Building and pushing Kroxylicious Container Images

To build the proxy and operator image, first build the project using :

```shell
mvn -Pdist package
```

as Maven will be responsible to build the container images as tgz files.

Once the project is built you should be able to see `kroxylicious-operator.img.tar.gz` and `kroxylicious-proxy.img.tar.gz` in the `target` folder of `kroxylicious-kubernetes/kroxylicious-operator` and `kroxylicious-app` directories.

Now if you want to push the Kroxylicious container and operator image to a specific registry like `quay.io` or `docker.io`, you can follow these steps:

**NOTE: Container runtime are illustrated using podman CLI. If you are using docker, replace podman with docker.**

First load the image from `tar.gz` file into podman daemon:

```shell
podman load <kroxylicious-operator.img.tar.gz-or-kroxylicious-proxy.img.tar.gz>
```

You can check the loaded image using:

```shell
podman images
```

Now you can tag the loaded image with the appropriate `quay.io` registry and username:

```shell
podman tag <loaded-image-name-or-id> quay.io/<your-username>/<repository-name>:<tag>
```

Once you have tagged the image, now you can push the image to `quay.io`:

```shell
podman push quay.io/<your-username>/<repository-name>:<tag>
```

Alternatively, to test locally made changes, push the built operator and proxy images into your Minikube.

```
minikube image load kroxylicious-kubernetes/kroxylicious-operator/target/kroxylicious-operator.img.tar.gz --alsologtostderr=true 2>&1 | tail -n1
minikube image load kroxylicious-app/target/kroxylicious-proxy.img.tar.gz --alsologtostderr=true 2>&1 | tail -n1
minikube image load kroxylicious-kubernetes/kroxylicious-admission/target/kroxylicious-webhook.img.tar.gz --alsologtostderr=true 2>&1 | tail -n1
```

> :warning: Some minikube container runtimes may not be able to load a gzipped tar (https://github.com/kubernetes/minikube/issues/21678), if the above commands report a failure 
> like `cache_images.go:265] failed pushing to: minikube`, then run:
> ```
> gunzip --to-stdout kroxylicious-kubernetes/kroxylicious-operator/target/kroxylicious-operator.img.tar.gz | minikube image load - --alsologtostderr=true 2>&1 | tail -n1
> gunzip --to-stdout kroxylicious-app/target/kroxylicious-proxy.img.tar.gz | minikube image load - --alsologtostderr=true 2>&1 | tail -n1
> gunzip --to-stdout kroxylicious-kubernetes/kroxylicious-admission/target/kroxylicious-webhook.img.tar.gz | minikube image load - --alsologtostderr=true 2>&1 | tail -n1
> ```

## IDE setup

### Intellij

The project requires JDK-21 to build and run the `integrationtests` module and the IDEA project is configured to build against an SDK
named `temurin-21`. A suggested way to install this is with [sdkman](https://sdkman.io/) using `sdk install java 21-tem`.

Run `mvn clean install -DskipTests` to install the project into your local maven repository (in `~/.m2`). This is necessary because
IDEA fails to synchronise the project if the kroxylicious maven plugin isn't available to maven.

Open the root `pom.xml` as a project.

Then navigate to `File > Project Structure > Project Settings` and update `SDK` to point at your install JDK 21 (it should be populated
as a suggestion if you used sdkman to install it).

In the IDEA Maven dialogue click on `Generate Sources and Update Folders For All Projects`.

Build the entire project by running `Build > Build Project` and then check that you can run `io.kroxylicious.it.FilterIT`

If you encounter any further issues with generated sources, you can try running `mvn clean install -DskipTests` again or running 
`Generate Sources and Update Folders` for the specific module that is having problems.

## Setting Up in Windows Using WSL
While Kroxylicious is a java application we've had reports of issues running the build natively on Windows and thus suggest using the Windows Subsystem for Linux (WSL) for development.
### Installing WSL

1. Enable the Windows Subsystem for Linux feature: To enable WSL, you need to enable the Windows Subsystem for Linux
   feature in the Windows Features dialog.
2. Install a Linux distribution from the Microsoft Store. The rest of these instructions assume a distribution (such as
   Ubuntu) which uses `apt` for package management, but the process should be similar for distributions using other
   package managers/ such as Fedora/`dnf`.
3. Launch the Linux distribution and Configure the Linux environment: After launching the Linux distribution, you can
   configure the environment by creating a user account and setting the password.
   With these steps, you should now have WSL installed and configured on your Windows system.
   For further assistance please see the [Microsoft documentation](https://learn.microsoft.com/en-us/windows/wsl/install)

### Ensure appropriate tooling available
1. Open the WSL window.
2. Update the packages using
    ```shell
    sudo apt update
    sudo apt upgrade
    ```
3. 
    1. Check the Java version by typing
      ```shell
      java --version
      ```
      Expect output similar to: 
      ```shell
      > java --version
   openjdk 21.0.8 2025-07-15 LTS
   OpenJDK Runtime Environment Temurin-21.0.8+9 (build 21.0.8+9-LTS)
   OpenJDK 64-Bit Server VM Temurin-21.0.8+9 (build 21.0.8+9-LTS, mixed mode, sharing
   ```
    2. Update if needed: sample update command like:
    ```shell
    sudo apt update
    sudo apt upgrade
    sudo apt install openjdk-21-jre-headless
    ```
4. Ensure GIT is available
   1. ```shell
      git --version
      ```
      Expect a version string similar to `git version 2.37.1 (Apple Git-137.1)`
   2. Follow the [WSL-git tutorial](https://learn.microsoft.com/en-us/windows/wsl/tutorials/wsl-git) if needed.
5. Checkout Kroxylicious to `${kroxylicious-checkout}`
6. Build & develop following the [standard build](#Build) instructions

## Running Integration Tests on Podman

### DOCKER_HOST environment variable

On Linux, it may be necessary to configure the `DOCKER_HOST` environment variable to allow the tests to correctly use test containers.

```shell
DOCKER_HOST=unix://$(podman info --format '{{.Host.RemoteSocket.Path}}')
export DOCKER_HOST
```

### Podman/Testcontainers incompatibility

There is an incompatibility between HTTP connection timeout expectations of 
[testcontainers-java](https://github.com/testcontainers/testcontainers-java) and the Podman API. This
can result in sporadic test failures when running the Integration Tests under Podman.  It manifests as
failed or hanging REST API calls that leads to test failures and test hangs.

It affects Linux and macOS.
On Linux it manifests as Http calls failing with a `Broken Pipe` exception. 
Similarly on macOS we see a `localhost:XXX failed to respond`.

To workaround around the issue, tune the `service_timeout` so that the timeout is in sympathy with the
expectations of the underlying HttpClient defaults.

Do so by following these instructions.

### macOS

Start the `podman` machine as normal, then:

```shell
echo 'mkdir -p /etc/containers/containers.conf.d && printf "[engine]\nservice_timeout=91\n" > /etc/containers/containers.conf.d/service-timeout.conf && systemctl restart podman.socket' |  podman machine ssh --username root --
```

### Linux

As a privileged user:

```shell
mkdir -p /etc/containers/containers.conf.d && printf "[engine]\nservice_timeout=91\n" > /etc/containers/containers.conf.d/service-timeout.conf && systemctl restart podman.socket
```

### Verify that the fix is effective

On Linux, start this command:
```shell
socat - UNIX-CONNECT:$(podman info --format '{{.Host.RemoteSocket.Path}}')
```
On macOS, start this command:
```shell
time socat - UNIX-CONNECT:/var/run/docker.sock
```
the send this input (including the empty line):
```
GET /version HTTP/1.1
Host: www.example.com

```

You'll see an API response.  If the service_timeout change is effective, the socat
will continue for 3 minutes.  If `socat` terminates after about 10 seconds, the workaround
has been applied ineffectively.

## Running integration tests with IO_Uring

THe integration test suite enables IO_Uring un-conditionally which may trigger issues with memory limits. Certain platforms e.g. Fedora default to running with `RLIMIT_MEMLOCK` set.

If you see test failures such as 
```shell
[ERROR] Errors:
[ERROR]   MockServerTest.testClientCanSendAndReceiveRPCToMock:47 » IllegalState failed to create a child event loop
```
or 
```shell
java.lang.IllegalStateException: failed to create a child event loop
...
Caused by: java.lang.RuntimeException: failed to allocate memory for io_uring ring; try raising memlock limit (see getrlimit(RLIMIT_MEMLOCK, ...) or ulimit -l): Cannot allocate memory
```

Raise the `RLIMIT_MEMLOCK` (see https://lwn.net/Articles/876288/ for a discussion on the merits or otherwise of the default) by adding entries to `/etc/security/limits.conf` (see https://access.redhat.com/solutions/61334 for details on the file) the updates will take effect in the next login shell.
example config entry:
```text
* hard memlock unlimited
* soft memlock unlimited
```

## Running system tests locally

### Prerequisites
* minikube ([install guide](https://minikube.sigs.k8s.io/docs/start/))
* helm ([install guide](https://helm.sh/docs/helm/helm_install/))
* User must have access to a container registry such as [quay.io](https://quay.io) or [docker.io](https://docker.io).
     Create a public accessible repository within the registry named `kroxylicious`.
* [OPTIONAL] aws cli ([install guide](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)): in case an AWS Cloud account is used for KMS.

### Environment variables
* `KROXYLICIOUS_OPERATOR_REGISTRY`: url to the registry where the image of kroxylicious operator is located. Default value: `quay.io`
* `KROXYLICIOUS_OPERATOR_ORG`: name of the organisation in the registry where kroxylicious operator is located. Default value: `kroxylicious`
* `KROXYLICIOUS_OPERATOR_IMAGE_NAME`: name of the image of kroxylicious operator to be used. Default value: `operator`
* `ARCHITECTURE`: architecture of the cluster where the test clients are deployed. Default value: `System.getProperty("os.arch")`
* `KROXYLICIOUS_OPERATOR_VERSION`: version of kroxylicious operator to be used. Default value: `${project.version}` in pom file
* `KROXYLICIOUS_OPERATOR_MANIFEST_SOURCE`: path of all-in-one yaml file or directory containing the operator install files. Used for operator yaml installation. Default value: `System.getProperty("user.dir") + "/target/kroxylicious-operator/install/"`
* `KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE`: released kroxylicious operator image that `OperatorUpgradeST` installs before upgrading to the version under test (`KROXYLICIOUS_OPERATOR_VERSION`). It must be tagged with a release version, which selects the install manifest to use. The default is the latest release, kept up to date by Renovate. Default value: `quay.io/kroxylicious/operator:0.26.0@sha256:b5e925cc99d10daceeed2087f47d22e9eb6aec8f19dcdc7f1c01e15250322211`
* `KROXYLICIOUS_OPERATOR_UPGRADE_FROM_MANIFEST`: path of the all-in-one install yaml of the operator release to upgrade from. Useful in disconnected environments. When unset, `kroxylicious-operator-<version>-install.yaml` is downloaded into `target/` from the GitHub release matching the tag of `KROXYLICIOUS_OPERATOR_UPGRADE_FROM_IMAGE`. Default value: empty
* `KROXYLICIOUS_ADMISSION_MANIFEST_SOURCE`: path of all-in-one yaml file or directory containing the admission webhook install files. Used for operator yaml installation. Default value: `System.getProperty("user.dir") + "/target/kroxylicious-operator/install/"`
* `KROXYLICIOUS_IMAGE`: image location of the kroxylicious (proxy) image. Defaults to `quay.io/kroxylicious/proxy:${project.version}`
* `KAFKA_VERSION`: kafka version to be used. Default value: `${kafka.version}` in pom file
* `STRIMZI_VERSION`: strimzi version to be used. Default value: `${strimzi.version}` in pom file
* `STRIMZI_NAMESPACE`: namespace used for strimzi cluster operator installation. Useful when strimzi is previously installed. Default value: `kafka`
* `SKIP_TEARDOWN`: variable for development purposes to avoid keep deploying and deleting deployments each run. Default value: `false`
* `SYNC_RESOURCES_DELETION`: variable for test diagnosis purposes to delete the resources synchronously. Default value: `false`
* `CONTAINER_CONFIG_PATH`: directory where `config.json` file is located. This file contains the pull secrets to be used by
the container engine. Default value: `$HOME/.docker/config.json`
* `SKIP_STRIMZI_INSTALL`: skip strimzi installation. Default value: `false`
* `KAFKA_CLIENT`: client used to produce/consume messages. Default value: `strimzi_test_client`. Currently supported values: `strimzi_test_client`, `kaf`, `kcat`, `python_test_client`
* `TEST_CLIENTS_IMAGE`: strimzi test client image to be used when running the tests. It is useful when running regression tests. Default value: `quay.io/strimzi-test-clients/test-clients:latest-kafka-${kafka.version}`
* `TEST_CLIENTS_JOSE4J_IMAGE`: image containing only `/jose4j.jar`, mounted as an [image volume](https://kubernetes.io/docs/concepts/storage/volumes/#image) onto the classpath of the strimzi test client by the OAUTHBEARER SASL termination test. Kafka 4.1+ clients load `jose4j` during OAUTHBEARER login but don't declare it as a dependency ([KAFKA-20184](https://issues.apache.org/jira/browse/KAFKA-20184)), and the test client image doesn't bundle it. The image is built by the `jose4j.yaml` GitHub workflow. Default value: `quay.io/kroxylicious/jose4j:0.9.7@sha256:8f7bcc7a5b4bd6b9c1995d09e971f02887484f2ba446b9b481b42a64a57d5121`
* `USE_CLOUD_KMS`: set to `true` in case AWS/Azure Cloud is used for Record Encryption System Tests. LocalStack/Lowkey-Vault will be used by default. Default value: `false`
* `KROXYLICIOUS_KMS_THALES_CIPHERTRUST_API_ENDPOINT`: URL of an existing Thales CipherTrust Manager instance, for example `https://ctm.example.com`. The CipherTrust Manager tests run only when this is set. The tests do not deploy CipherTrust Manager, it must already be running.
* `KROXYLICIOUS_KMS_THALES_CIPHERTRUST_AUTH_MODE`: must be set to `PASSWORD`. The system tests currently support only username and password authentication.
* `KROXYLICIOUS_KMS_THALES_CIPHERTRUST_USERNAME` / `KROXYLICIOUS_KMS_THALES_CIPHERTRUST_PASSWORD`: credentials of a CipherTrust Manager user that is allowed to create, rotate and delete keys, and to use them to encrypt and decrypt. They are copied into the `KafkaProtocolFilter` resource that configures the proxy.
* `KROXYLICIOUS_KMS_THALES_CIPHERTRUST_TLS_INSECURE`: set to `true` to skip verification of the CipherTrust Manager server certificate, which is self-signed by default. Default value: `false`
* `AWS_REGION`: region of the AWS Cloud account to be used for KMS management. Default value: `us-east-2`
* `AWS_ACCESS_KEY_ID`: key id of the aws account with admin permissions to be used for KMS management. Mandatory when `AWS_USE_CLOUD` is `true`. Default value: `test`
* `AWS_SECRET_ACCESS_KEY`: secret access key of the aws account with admin permissions to be used for KMS management. Mandatory when `AWS_USE_CLOUD` is `true`. Default value: `test`
* `AWS_KROXYLICIOUS_ACCESS_KEY_ID`: key id of the aws account to be used for Kroxylicious config Map to encrypt/decrypt the messages. Mandatory when `AWS_USE_CLOUD` is `true`. Default value: `test`
* `AWS_KROXYLICIOUS_SECRET_ACCESS_KEY`: secret access key of the aws account to be used for Kroxylicious config Map to encrypt/decrypt the messages. Mandatory when `AWS_USE_CLOUD` is `true`. Default value: `test`
* `CURL_IMAGE`: curl image to be used in the corresponding arch for metrics tests. Default value: `mirror.gcr.io/curlimages/curl:8.18.0`

### Launch system tests
First of all, start Minikube:

```shell
minikube start --cpus 4 --container-runtime=containerd
```

The OAUTHBEARER SASL termination test uses a Kubernetes image volume, which needs a container runtime that supports
them (containerd 2.1+ or CRI-O 1.31+). Minikube's `docker` runtime doesn't, hence `--container-runtime=containerd`.

By default, the system tests will pull the Operator from `quay.io/kroxylicious/operator:${project.version}` and the Proxy from `quay.io/kroxylicious/proxy:${project.version}`.
These will be the latest images built by CI.  You can change this behaviour by setting the environment variables shown in the table above.

Alternatively, to run system tests against locally made changes, push the built operator and proxy images into your Minikube. Refer to section [Building and pushing Kroxylicious Container Images](#building-and-pushing-kroxylicious-container-images).

Run the system tests like this:

```
mvn clean verify -Psystemtest -Pdist -DskipDocs=true
```

## Rendering documentation

For information on updating and rendering the documentation, see the `kroxylicious-docs` directory [README](kroxylicious-docs/README.md). 

## Producing an Asciinema Cast

There are some helper scripts that can reduce the manual work when producing an [asciinema](https://asciinema.org)
terminal cast.  There are a couple of scripts/programs that are used in consort.

* [extract-markdown-fencedcodeblocks.sh](./scripts/extract-markdown-fencedcodeblocks.sh) extracts fenced code blocks from a 
  Markdown document.  The list of commands is sent to stdout. The script also understands a non-standard extension to 
  the fenced code-block declaration: `prompt` assignments are treated as a comment that will proceed the command
  specified by fenced code-block. This can be used to provide narration.
  ````
     Lorem ipsum dolor sit amet
     ```shell { prompt="let's install the starnet client" }
        dnf install starnet-client
     ```
  ````
* [demoizer.sh](./scripts/demoizer.sh) takes a list of commands and executes each one.  It uses expect(1) to simulate
  a human typing the commands. It is designed to executed within the asciinema session.
* [asciinema-edit](https://github.com/cirocosta/asciinema-edit) used to quantise the periods of inactivity

The whole process looks like this:

```shell
# Extract the commands and narration
./scripts/extract-markdown-fencedcodeblocks.sh < path/to/some/markdown.md > /tmp/cmds
asciinema rec --overwrite --command './scripts/demoizer.sh /tmp/cmds .' demo.cast
# Uses quantize to reduce lengthy periods of inactivity resulting from awaits for resource to come ready etc.
asciinema-edit quantize --range 5 demo.cast > demo_processed.cast
asciinema upload demo_processed.cast
```

## Continuous Integration

We use GitHub Actions for our build and release workflows. See [.github/AUTOMATION_README.md](.github/AUTOMATION_README.md) for information
about working with the actions.

### Merge queues
Currently, our CI uses merge queues. With that we don't need to manually update our PR before merging, a Committer will add it to the queue, 
and it will be merged when ready.

A pull request can be removed from the merge queue if it no longer meets merge requirements or if a queue check fails.

There are a number of reasons a pull request can be removed from a merge queue:

* Configured CI service is reporting test failures for a merge group
* Timed out awaiting a successful CI result based off the configured timeout setting
* Committer requesting a removal via the API or merge queue interface
* Branch protection failure that could not automatically be resolved

If you want to see how merge queues work, see [Merge Queues](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/merging-a-pull-request-with-a-merge-queue).

### Container image architectures

The set of CPU architectures we can build container images for is defined in
[.github/workflows/config/arch-matrix.json](.github/workflows/config/arch-matrix.json). Each entry is keyed by the
Docker/GOARCH name of the architecture (`amd64`, `arm64`, `ppc64le`, `s390x`) because that is the spelling needed by
image tags, OCI platform strings and labels. The value records everything CI needs to know to build for it:

| Field          | Meaning                                                                                                                 |
|----------------|-------------------------------------------------------------------------------------------------------------------------|
| `enabled`      | Whether the architecture can be built at all. An entry describes an architecture we intend to support; it is only selectable once the Maven profile and runners it needs exist. Asking for a disabled architecture is an error rather than a silent skip. |
| `default`      | Build this architecture on pull requests that do not request architectures by label, see below.                        |
| `runs-on`      | The GitHub Actions runner label to build on - either a native runner or an `ubuntu-latest` runner using emulation.       |
| `dist-profile` | The Maven profiles to activate when building the distribution, which select the architecture's native binaries. The `arm64` entry uses the `aarch64` profile because that is what Maven and Netty call the classifier. |
| `qemu`         | Whether the build needs QEMU emulation, i.e. there is no native runner for this architecture.                            |
| `target-netty-classifier` | What Netty calls this architecture in its native library filenames (`x86_64`, `aarch_64`), or `null` where Netty publishes no natives for it. The built image is checked to contain its own target's classifier and no other target's, so a `null` entry still asserts that nothing foreign leaked in. |

Adding an architecture is a matter of adding an entry here and setting `enabled` once the Maven profile selecting its
native binaries exists; nothing in the workflows names architectures individually.

#### Requesting architectures on a pull request

An unlabelled pull request builds the architectures marked `default` in the architecture matrix, because building every
architecture on every pull request is slow and most changes cannot break an architecture selectively.

To choose the architectures yourself, label the pull request `platform/<arch>`, where `<arch>` is a key of the
architecture matrix - for example `platform/s390x` or `platform/arm64`. The labels combine with each other, so
`platform/arm64` plus `platform/ppc64le` builds both, but they do not combine with the defaults: as soon as there is
one `platform/<arch>` label the labels decide the whole set, and `default` no longer applies. A pull request labelled
only `platform/s390x` therefore builds s390x alone, not s390x and amd64 - add `platform/amd64` as well if you want
the default architecture too.

A `platform/<arch>` label whose `<arch>` is not a key of the architecture matrix fails the build rather than being ignored: a
green amd64 build is worse than no build at all when the author was aiming at s390x. The build fails if any label is
unrecognised, including when other labels did match, so a pull request labelled `platform/amd64` and `platform/arm`
fails instead of quietly building amd64. Label matching is exact, so `platform/AMD64` and `platform/arm` are both
errors.

Which architectures a build covers follows whether it publishes. Pushes to `main` and release staging build every
enabled architecture in the architecture matrix, because those produce the images users consume. Merge queue runs build the
defaults, like an unlabelled pull request: they are a check that the queued changes build together, not a publishing
step, so they stay cheap.

A `platform/<arch>` label only takes effect on the pull request's next push - the workflow reads the label from the
pull request event payload, and re-running a workflow replays that same payload rather than fetching the current
labels. Add the label, then push a new commit (or amend and force-push) to pick it up; re-running the existing run
will not.

The `platform/<arch>` labels are a general-purpose convention rather than a CI-only one; the same labels are used on
issues to record which architecture a bug affects.

### Multi-arch manifests and tagging

The proxy image is built once per architecture and pushed under a per-arch intermediate tag (for example
`commit-<SHA>-amd64`). A separate `publish-proxy-manifest` job then merges those per-arch images into a single
multi-arch manifest list, published under the final tag (`commit-<SHA>`, a version tag, or a `<version>-SNAPSHOT`
tag). That job also verifies the published manifest references exactly the per-arch images that were just built -
nothing missing, and nothing unexpected such as a stale digest from a previous run.

The operator and admission webhook images don't go through this two-stage build - Buildx builds all of their target
platforms in one multi-platform build and pushes the manifest list directly.

Per-arch intermediate tags are build artifacts, not something to pull directly: only the manifest-list tags
(`commit-<SHA>`, version tags, `<version>-SNAPSHOT`) are documented for consumption - see
[RELEASING.md](RELEASING.md#container-image-tags).

### Using the GitHub CI workflows against a fork

All CI [workflows](.github/workflows) defined by the project are expected to execute within the context of a fork, apart from [docker workflow](.github/workflows/docker.yaml).
To enable the docker workflow, you need to configure three repository [variables](https://docs.github.com/en/actions/learn-github-actions/variables)
and one repository [secret](https://docs.github.com/en/actions/security-guides/using-secrets-in-github-actions).

* `REGISTRY_SERVER` variable - the server of the container registry service e.g. `quay.io` or `docker.io`
* `REGISTRY_ORGANISATION` variable - the organization of the container registry service e.g. `kroxylicious` or `yourusername`
* `PROXY_IMAGE_NAME` variable - the image name e.g. `kroxylicious`
* `OPERATOR_IMAGE_NAME` variable - the image name e.g. `operator`
* `REGISTRY_USERNAME` variable - your username on the service (or username of your robot account)
* `REGISTRY_TOKEN` secret - the access token that corresponds to `REGISTRY_USERNAME` 

The workflow will push the container image to `${REGISTRY_DESTINATION}` so ensure that the `${REGISTRY_USERNAME}` user has sufficient write privileges. 

## DCO Signoff

The project requires that all commits are signed-off, indicating that _you_ certify the changes with the [Developer
Certificate of Origin (DCO)](./DCO.txt).

### Automatic Signoff via Git Hook

A prepare-commit-msg hook automatically adds the `Signed-off-by:` trailer to your commits. To set this up:

1. Copy the hook template to your local git hooks directory:
   ```shell
   cp scripts/git-hooks/prepare-commit-msg .git/hooks/prepare-commit-msg
   chmod +x .git/hooks/prepare-commit-msg
   ```

2. Verify the hook is working:
   ```shell
   git commit -m "test commit"
   git log -1 --format=%B
   ```
   You should see `Signed-off-by: Your Name <your.email@example.com>` at the end.

### Manual Signoff (Alternative)

If you prefer not to use the hook, you can sign off commits manually:
- Use `git commit -s` for each commit in your pull request
- Or use `git rebase --signoff _your-branch_` to sign off multiple commits

### AI Disclosure Requirement

When AI tools (like Claude Code, GitHub Copilot, etc.) assist with your code changes, add an `Assisted-by:` trailer to document this:

**Format:** `Assisted-by: <AI-name> <model> <email>`

**Examples:**
```
Assisted-by: Claude Sonnet 4.5 <noreply@anthropic.com>
Assisted-by: Claude Opus 4.6 <noreply@anthropic.com>
```

**Placement:** After the commit message body, before the `Signed-off-by:` trailer.

**Complete example:**
```
feat(filters): add request throttling

Implements configurable rate limiting with per-client quotas.

Assisted-by: Claude Sonnet 4.5 <noreply@anthropic.com>
Signed-off-by: Jane Developer <jane@example.com>
```

This practice maintains transparency about AI assistance in our development process while preserving the human developer's accountability for the final code.

# Development Guide for Kroxylicious Operator

This is the development guide for Kroxylicious operator for Kubernetes.

## Hacking and Debugging

If you want to iterate quickly on the operator the simplest way is to run it as a process on your host (i.e. *not* running it within a Kubernetes cluster).

Note: The Integration Tests will only run if your kubectl context is pointing at a cluster. For development, we recommend using  `minikube`, for example:

```bash
minikube start --kubernetes-version=latest
````

You should now be able to run the tests using `mvn`.

If you want to run the `OperatorMain` (e.g. from your IDE, maybe for debugging) then you'll need to install the CRD:

```bash
kubectl apply -f kroxylicious-kubernetes/kroxylicious-kubernetes-api/src/main/resources/META-INF/fabric8
```

You should now be able to play around with `KafkaProxy` CRs; read the "Creating a `KafkaProxy`" section.

Alternatively you can build the operator and run it within Kubernetes by following the instructions below.

## Building the operator

Refer to section [Building and pushing Kroxylicious Container Images](#building-and-pushing-kroxylicious-container-images).

## Installing the operator

Spin up a minikube cluster:

```bash
minikube start --kubernetes-version=latest
````

## Installing the operator

```bash
kubectl apply -f kroxylicious-kubernetes/kroxylicious-operator/target/packaged/install 
```

You can check that worked with something like

```bash
kubectl logs -n kroxylicious-operator deployment/kroxylicious-operator -c operator
```

## Changing the Operand Image deployed by the Operator

Sometimes we want to use the Operator to deploy a different Proxy image than the default. We can control this by setting 
the KROXYLICIOUS_IMAGE environment variable on the operators container.

```bash
kubectl set env deployment/kroxylicious-operator -nkroxylicious-operator KROXYLICIOUS_IMAGE=${YOUR IMAGE}
```

## Creating a `KafkaProxy`

```bash
kubectl apply -f kroxylicious-kubernetes/kroxylicious-operator/target/packaged/examples/simple/
```

You can check that worked with something like

```bash
kubectl get proxy simple -n my-proxy -o jsonpath='{.status}'
```

## Testing

To test things properly you'll need to point your virtual clusters at a running Kafka and also run a Kafka client so the proxy is handling some load.

### System Tests

The Kroxylicious system test suite uses the operator to deploy resources, so tests can be written in
java and executed locally in one's IDE. They do however require access to a Kubernetes clusters (usually minikube) and
helm, with the appropriate RBAC permissions to install operators and provision resources.

System tests are slow running things and are often difficult to diagnose issues just from external observation. To
support developers working with the operator while the tests execute the system test framework will enable remote debug
connections to the Kroxylicious Operator and create a LoadBalancer service (`debug-kroxylicious-operator`) to expose it.
Running `minikube tunnel` will make that available to the IDE, thus allowing developers to connect to the operator and
add breakpoints and step through execution. Note if we find ourselves doing this regularly we should look at improving
our unit test coverage and logging to make the diagnosis and avoidance of such issues much easier in less accessible
environments.

## Manual testing

To help simplify local testing we also have a simple composefile in `compose/kafka-compose.yaml`. See the [compose/README.md](./compose/README.md) for details about how to use the proxy deployed.

## Changelog Entries

User-facing changes must be documented by adding a YAML entry file to `changelog/unreleased/`.
Not every commit needs a changelog entry e.g. documentation fixes, internal build tooling changes, etc.

**File naming:** `<zero-padded-5-digit-issue-number>-<short-slug>.yaml` (e.g. `01234-add-record-encryption.yaml`). The zero-padding ensures entries sort in numeric order. CI enforces this format.

**Entry format:**
```yaml
title: "feat(runtime): add graceful shutdown with configurable drain timeout"
type: added
merge_requests:    # use for PRs (only the first is rendered as a link prefix)
  - 1234
# or:
issues:            # use for issues (only the first is rendered as a link prefix)
  - 5678
links:             # optional: links to external resources, e.g. design docs or CVE records
  - name: CVE-2025-12345
    url: https://www.cve.org/CVERecord?id=CVE-2025-12345
authors:           # optional: credit the change's author(s)
  - name: Your Name
    nick: yourhandle
    url: https://github.com/yourhandle
important_notes:   # optional: appear under "Changes, deprecations and removals"
  - "Migration required: replace `oldConfig` with `newConfig`."
  - "`OldClass` is deprecated; use `NewClass` instead."
```

The `title` always appears in the main version section. If the change also requires a migration note or deprecation callout, add one or more `important_notes` - these appear as sub-bullets under the same entry in the "Changes, deprecations and removals" section.

Each `links` entry is rendered after the title as a bracketed link, e.g. `([CVE-2025-12345](https://...))`. Use links for design documents, CVE records, or other external resources relevant to the change. `authors` are rendered after the title as `(thanks [@yourhandle](https://github.com/yourhandle))` - the `nick` (prefixed with `@`) is preferred over `name`, and `url` is optional.

**`type`** - pick the one that best describes the change (the `title` should still follow [Conventional Commits](https://www.conventionalcommits.org/), but the `type` field must be one of the values [logchange](https://github.com/logchange/logchange) accepts):

| Type               | Use for                                                            |
|--------------------|--------------------------------------------------------------------|
| `added`            | New features, capabilities, or configuration options               |
| `changed`          | Changes to existing behaviour                                      |
| `deprecated`       | Deprecations of features or APIs                                   |
| `removed`          | Removals of features or APIs                                       |
| `fixed`            | Bug fixes                                                          |
| `security`         | Security fixes                                                     |
| `build`            | Build system changes (used by Dependabot and Renovate)             |
| `other`            | Performance improvements or user-visible refactoring               |

Simple example (no migration notes):

```yaml
# changelog/unreleased/01234-add-cool-feature.yaml
title: "feat(runtime): add cool new feature"
type: added
merge_requests:
  - 1234
```

Example with migration notes:

```yaml
# changelog/unreleased/01234-add-cool-feature.yaml
title: "feat(runtime): add cool new feature"
type: added
merge_requests:
  - 1234
important_notes:
  - |
    The new feature changes how X behaves. Users relying on the old behaviour should migrate by doing Y.
    * Option A: does this
    * Option B: does that
  - "**Behaviour change**: `OldClass.method()` now throws `SomeException` if Z."
```

`CHANGELOG.md` is regenerated automatically during the release process - contributors do not need to update it. The Maven `validate` phase lints changelog entries and checks their filenames, so contributors receive the same feedback locally as in CI.

# Deprecation Policy

We want to let users know about upcoming changes to APIs and give them sufficient time to adapt. The following policy
describes how we'll do that.  It will apply until the project reaches its 1.0 release.

When there is an API deprecation, it must be announced in the [CHANGELOG](./CHANGELOG.md) of the coming release under
a section title "Changes, deprecations and removals".

Deprecated features become eligible for removal in the third minor release made following the release with the 
deprecation announcement.  There is an additional condition that at least three months must have elapsed too.  When
a deprecated feature is removed in a release, the removal should be documented under "Changes, deprecations and removals"
in the changelog.

Where technically possible, the production code should emit a warning if it detects the use of deprecated feature.  This
will serve to prompt the user to migrate to the new API.
