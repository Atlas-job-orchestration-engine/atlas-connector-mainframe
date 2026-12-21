# Atlas mainframe connector and agents

This working copy contains the original audit as a baseline. Run commands from this directory. Keep the copied Vault simulator credentials private and use them only for local simulation.

## Dispatch and observations

1. Atlas writes an EXECUTION_REQUESTED event to `atlas.execution.requested.mainframe.v1`.
2. jclcli checks identity, target and job definition versions, and the submission deadline. One SQL join reads the active target and exact LPAR. The connector gets mTLS credentials from Vault and posts to `/agent/jobs`.
3. A successful POST returns **HTTP 202 with no body** after the agent records acceptance. This is the only dispatch receipt. There is no callback, job query or native result processing in jclcli. Atlas owns business retries. The connector has no listener retry backoff and makes one dispatch call per delivery. Kafka may still redeliver.
4. The agent writes observations to a persistent local queue and sends them directly to `atlas.execution.observed.mainframe.v1`. Atlas should deduplicate by eventId and order by observationSequence. Hercules emits SUBMITTED first. z/OS currently emits only the outcome. Agree on MONITORING_UNKNOWN with executionStatus UNKNOWN before connecting a strict Atlas consumer. Missing evidence or monitor timeout requires investigation.

## Linux setup

Use Java 21 and Maven for jclcli. The agent build scripts target Java 8 and use the local Maven cache or M2_REPO. The required artifacts are kafka-clients 3.8.1, slf4j-api 1.7.36, Jackson core and databind 2.21.8 and jackson-annotations 2.21.

```bash
mvn -f jclcli/pom.xml clean verify
bash hercules-agent/build.sh
bash zos-agent/build.sh
python3 smoke_agents.py
```

The smoke test needs OpenSSL, keytool, Java and local sockets on Linux. It uses temporary keys, a fake Vault endpoint, a simulated mvsMF service and simulated dcat, submit and tsocmd commands. Kafka is deliberately unavailable. The test checks pending observations, duplicate suppression, restart recovery, mTLS and deadline handling. Run it on a development machine without /bin/submit.

Use the [connector environment table](jclcli/README.md#configuration-environment-variables). For an isolated local stack use `docker compose -p cli-fixed -f jclcli/compose.yml up -d` with free ports and container names. The SQL files under jclcli/db/init run on first initialization of an empty PostgreSQL volume only. Existing installations need both tables and an active target and LPAR. Avoid running the original and copied consumers in the same group during tests.

Set VAULT_TOKEN separately in the simulator, connector and agent environments. For local vault-sim only, set VAULT_ADDR=http://127.0.0.1:8200 and ALLOW_HTTP_VAULT=true in both clients. Start the simulator with `python3 vault-sim/vault_server.py`. Otherwise use HTTPS Vault KV v2. Set the broker and Vault settings in each service environment.

## Mainframe member submission

Both agents require a library and member such as `HERC01.TEST.CNTL(PRDTEST1)`. The seeded target will be rejected if that member is missing, even if a matching Linux file exists. Keep the JCL in MVS and grant the submit account read access to the approved libraries and permission to submit jobs. Neither agent creates or edits members. Validation and submission are separate operations. Control changes to the library during dispatch.

Hercules uses mvsMF. The agent reads the exact member into memory with GET on `/zosmf/restfiles/ds/DSN(MEMBER)` to check the JOB statement and named steps. It sends only a JSON dataset reference such as `{"file":"//'HERC01.TEST.CNTL(PRDTEST1)'"}` to PUT `/zosmf/restjobs/jobs`. mvsMF handles JES submission and may adjust the in-stream JOB card for the submitter. The stored member stays unchanged. There is no local JCL directory or card reader fallback.

Run `./start-all.sh` from a stopped stack. It starts PostgreSQL, Kafka, Hercules TK5, Vault simulator, the Hercules agent, the connector and Mock Atlas without prompting. Empty PostgreSQL storage is initialized from `jclcli/db/init`. Normal starts preserve existing data. Docker ports are published on loopback. The connector uses 8081 so TK5 HTTPD can use 8080.

On a host with user systemd the stack runs under `atlas-local.service`. Follow startup with `tail -f .run-logs/startup.log`. Wait for the TK5 shutdown sequence to finish before stopping its unit. The Docker containers are managed separately.

The local endpoint `http://127.0.0.1:8080` uses `~/.config/atlas/tk5-login`, a mode 0600 file owned by the current user with the username and password on separate lines. To override it, export both `MVSMF_USER` and `MVSMF_PASS`. Remote endpoints require HTTPS and explicit credentials. Only the Hercules agent receives the login among the application services.

The hardcopy file must be readable before submission. The agent matches newly appended TK5 records to the returned JES job ID and job name. It checks $HASP100, $HASP373, each named step RC in order, and $HASP395. Complex procedures, conditional skips and alternate output formats need additional qualification.

Optional Hercules settings

- HERC_MAX_ACTIVE sets the simultaneous monitor limit, 1 by default and 1–64 accepted. Only distinct job names may run concurrently. Writes are serialized. Size by measurement and keep Atlas admission below the proven limit.
- HERC_JCL_MANIFEST can name a read-only Java properties file. Keys use the uppercase DSN and version, for example `HERC01.TEST.CNTL(PRDTEST1)@1`. The value is the SHA-256 hex digest of the UTF-8 member text returned by mvsMF including line endings. Unknown or mismatched entries return 422. This checks the read response only. mvsMF reopens the member for submission. The response limit is 1 MiB.
- Keep the hardcopy log append-only during execution. Rotation or truncation can lead to UNKNOWN. Never share a job name with another submitter. Separate state roots alone do not prevent duplicate execution.
- HERC_ATTEMPT_GUARD_DIR optionally points every Hercules agent in one ownership domain at the same pre-provisioned restricted directory. A CREATE_NEW reservation for tenant and attempt precedes the mvsMF request. A second agent returns 409. The directory must support globally atomic exclusive create and durable metadata. A missing mount must fail closed at deployment. Backfill historical reservations or drain and reconcile outstanding work before enabling this setting. Keep reservations through every replay and restore window. Never remove one to force a replay. This does not fence an old writer, protect a different attempt ID or coordinate unrelated installations.

```bash
umask 077
export AGENT_STATE_DIR="$HOME/.local/state/atlas/hercules-t001"
export LPAR_ID=t001 LPAR_SID=PRD1 AGENT_PORT=8443
export AGENT_MTLS_REF=vault://secret/data/mainframe/lpars/t001/agent-mtls
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_OBSERVATION_TOPIC=atlas.execution.observed.mainframe.v1
java -jar hercules-agent/hercules-lpar-agent.jar
```

Start the configured connector with `java -jar jclcli/target/tk5-jcl-cli-0.0.1-SNAPSHOT.jar`. Use a future submissionDeadlineAt. Start mock Atlas with its existing instructions. Only predefined JCL is executed. Parameters are carried as metadata and are never interpolated into JCL.

On z/OS the agent reads the member using IBM Z Open Automation Utilities `dcat "DSN(MEMBER)"` and calls USS `submit -j "//'DSN(MEMBER)'"` with no inline input. Install ZOAU and make dcat, submit and tsocmd available on the agent PATH. A missing or unreadable member or unavailable dcat blocks submission.

For z/OS deploy zos-agent/zos-lpar-agent.jar with its own persistent AGENT_STATE_DIR, Vault secret and trusted certificates, actual LPAR_ID and LPAR_SID, reachable brokers and HTTPS port. Set agent_type to ZOS_AGENT and auth_mode to MTLS. Use the same topic as Atlas. Verify USS character conversion, dataset permissions, submit, tsocmd STATUS and OUTPUT formats on a real test LPAR before rollout.

## Failure handling and recovery

- Provision the execution topic, its .DLT suffix and KAFKA_OBSERVATION_TOPIC for the connector. Failed dispatch with usable request identity produces EXECUTION_OBSERVED with observationKind DISPATCH_UNCONFIRMED, executionStatus UNKNOWN and sequence 0 before DLT publication. Malformed or uncorrelatable records only go to DLT. The error code distinguishes deadline, rejection, unavailability, conflict and transport uncertainty. Atlas must support sequence 0 without native evidence and never downgrade a later sequence. An UNKNOWN is not permission to resubmit. Agree this contract before rolling out the connector.
- Broker publication failure prevents recovery commit. Redelivery can repeat an HTTP request. Preserve tenantId, attemptId, payload and route on redelivery. Repeated accepted requests return 202, conflicting or unconfirmed requests 409. Use only one persistent agent directory per ownership domain. Never reroute a live attempt to a fresh journal. Atlas must deduplicate by eventId and reconcile conflicting outcomes by attempt and sequence.
- A .claim reserves the attempt. A JOBNAME.hold precedes the mvsMF submission. A .accepted resumes monitoring after restart. A hold without acceptance yields UNKNOWN on restart. Timeout or uncertain evidence retains the hold and blocks that job name. Stop intake, inspect JES history, compare the hold, claim, receipt and observations and obtain an audited disposition. Only after confirming no native work remains, stop the agent and archive the affected hold outside the directory. Keep attempt records. Before upgrading reconcile legacy outstanding attempts that lack holds or step metadata. Do not roll back to an agent that ignores holds with unresolved jobs.
- Pending observations are delivered in batches of up to 16. A pending sequence 1 blocks sequence 2 for that attempt. Corrupt files stay for repair and degrade readiness while unaffected pending files can progress. Publication can repeat after a crash. Storage failures require inspection before restart. Linux directory metadata is forced after journal changes. The agent stops new admissions below 64 MiB free. Monitor inodes, free bytes, pending age, unmatched claims, holds, UNKNOWN and DLT. There is no automatic history deletion. To reduce active-directory scans, stop the Hercules agent and run `java -cp hercules-agent/hercules-lpar-agent.jar ArchiveHistory 30` with the same AGENT_STATE_DIR. The example moves broker-confirmed native terminal records at least 30 days old (by file modification time) into sharded history under that directory. The same journal lock prevents concurrent maintenance. Keep the entire history with the live state for duplicate checks. It still consumes disk. Older agents cannot see archived claims. Do not downgrade after archival. Move or delete records outside the journal only under an approved retention and replay policy.
- Use dedicated trust chains, scoped Kafka ACLs, encrypted connections and read-only registry access. Keep local simulator settings out of production. Rotate agent certificates by coordinated restart. Test regional restore, different job mixes and power loss before critical use.

## Verification

From this directory run the build and smoke commands above. Maven verify includes an isolated embedded Kafka test. Local sockets must be available. After building Hercules run the additional tests with fresh temporary state.

```bash
out=$(mktemp -d)
jar=hercules-agent/hercules-lpar-agent.jar
javac -cp "$jar" -d "$out" hercules-agent/test/*.java
java -cp "$out:$jar" HardcopyTest
AGENT_STATE_DIR=$(mktemp -d) java -cp "$out:$jar" JournalTest
```
