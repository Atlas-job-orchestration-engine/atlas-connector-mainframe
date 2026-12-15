# Multi-LPAR Hercules TK5 & External Agent Control Plane

This repository provides:
1. **Multi-LPAR Hercules + MVS-TK5 Provisioning & Lifecycle Scripts** (`mainframe/scripts/`)
2. **In-LPAR Agent Setup & JCL/BREXX Templates** (`mainframe/templates/`)
3. **Spring Boot Multi-LPAR Agent & REST/Kafka Control Plane** (`src/main/java/com/example/jclcli/`)

> **Backup Note:** Your original single-TK5 codebase is preserved in git branch `backup/initial-single-tk5` and tag `v0.1-single-tk5-backup`.

---

## Architecture Overview

Hercules emulates one mainframe system image per process (it does not emulate PR/SM inside a single process). To emulate an enterprise mainframe with multiple LPARs:
- Each LPAR runs in its own isolated TK5 directory (`prod`, `uat`, `batch`) with its own DASD copy.
- All LPARs keep `CPUSERIAL=000611` and `CPUMODEL=3033` with `LPARNUM BASIC` (required so MVS 3.8j under `ARCHLVL S/370` IPLs cleanly), while each partition has its own `LPARNAME` (`PROD`/`UAT`/`BATCH`), unique MVS `SID` (`PRD1`/`UAT1`/`BAT1`), and non-overlapping host ports (`local_conf/tk5.parm` port offsets `+0`/`+100`/`+200`).

| LPAR ID | `LPARNAME` | `SID` | `CPUMODEL` / `SERIAL` | TN3270 (`CNSLPORT`) | 3505 Reader | Hercules HTTP | In-MVS `HTTPD`/`mvsMF` | Port Offset |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `prod` | `PROD` | `PRD1` | `3033` / `000611` | `3270` | `3505` | `8038` | `8080` | `+0` |
| `uat` | `UAT` | `UAT1` | `3033` / `000611` | `3271` | `3506` | `8039` | `8081` | `+100` |
| `batch` | `BATCH` | `BAT1` | `3033` / `000611` | `3272` | `3507` | `8040` | `8082` | `+200` |

---

## Step 1: Provision & Start the Emulated LPARs

Make sure your golden TK5 instance is **stopped cleanly** before cloning its DASD volumes, then run:

```bash
./mainframe/scripts/provision-lpars.sh /home/srivatsan/mainframe/mvs-tk5 /home/srivatsan/mainframe/lpars
```

Start and check all LPARs:

```bash
./mainframe/scripts/lpar-ctl.sh start all
./mainframe/scripts/lpar-ctl.sh status
```

Connect TN3270 terminals to each LPAR:

```bash
c3270 127.0.0.1:3270   # PROD
c3270 127.0.0.1:3271   # UAT
c3270 127.0.0.1:3272   # BATCH
```

---

## Step 2: Configure Inside Each MVS LPAR (Manual MVS Steps)

1. **Assign unique MVS System ID (`SID`) per LPAR:**
   - Submit `<lpar>/jcl/lpar-setup/02_set_smf_sid.jcl` (or inspect `SYS1.PARMLIB(SMFPRM00)` in RPF / via `mvsMF` `/zosmf/restfiles/ds/SYS1.PARMLIB(SMFPRM00)`).
   - Set `SID=PRD1` (`prod`), `SID=UAT1` (`uat`), `SID=BAT1` (`batch`).
   - On the first reboot after changing `SID=`, MVS 3.8j JES2 displays `$HASP435 SYSTEM PARAMETER TABLE ERROR` under `WARM,NOREQ` because the JES2 checkpoint still holds the previous system name (`TK5R`). Reply `/S JES2,,,PARM='COLD,NOREQ'` once to rebuild the checkpoint; subsequent IPLs warm-start cleanly.

2. **Enable & isolate the In-LPAR Agents (`HTTPD` + `mvsMF`, `LPARAGNT`, `FTPD`):**
   - TK5 includes `HTTPD 4.5.1` (`mvsMF`), `FTPD`, and `UFSD` started tasks, plus the persistent push-event agent **`LPARAGNT`** (`SYS2.EXEC(LPARAGNT)` + `SYS2.PROCLIB(LPARAGNT)`).
   - Update `SYS2.SYSINLIB(HTTPPRM0)` per LPAR with distinct ports (`PORT=8080` on `prod`, `PORT=8081` on `uat`, `PORT=8082` on `batch`), and isolate `SYS2.SYSINLIB(FTPDPRM0)` (`SRVPORT=2121`/`2122`/`2123`, `PASVPORTS=22001-22200`/`22201-22400`/`22401-22600`) so they do not collide on the Linux host TCP stack.
   - `SYS2.SYSINLIB(AGNTPRM0)` configures `LPARAGNT` per LPAR (`LPAR_ID`, `SID`, `CALLBACK_HOST`, `CALLBACK_PORT`, `CALLBACK_PATH`) to push HTTP/1.1 `JOB_TERMINATED` callbacks out to `POST /internal/lpars/{lparId}/events` whenever any batch job finishes, ABENDs, or hits a JCL error — so the Java connector runs in **`PUSH` mode (`wait-mode=PUSH`) with zero status polling**.
   - Both `HTTPD` and `LPARAGNT` start automatically at IPL (`SYS1.PARMLIB(STARTSTD)`), or manually from MVS console:
     ```text
     S HTTPD
     S LPARAGNT
     ```
   - **No `mvsMF`?** Set `LPAR_<ID>_WAIT_MODE=POLL` (or `AUTO`) and the Java connector falls back to Hercules `3505` socket submission + Hercules HTTP console (`8038`/`8039`/`8040`) + `prt/prt00e.txt` spool parsing.

3. **(Optional) Install the native BREXX370 queue helper:**
   - Upload `mainframe/templates/rexx/jstat.rexx` into `HERC01.EXEC(JSTAT)` and run `RX 'HERC01.EXEC(JSTAT)' 'JOBNAME'` inside TSO.

---

## Step 3: Run the External Control Plane / Agents

### Topology A: Single Multi-LPAR Gateway + Agent (Default)
Runs one Spring Boot instance on port `9080` routing across `prod`, `uat`, and `batch`:

```bash
mvn spring-boot:run
```

Enable interactive CLI too:
```bash
TK5_CLI_ENABLED=true mvn spring-boot:run
```

Enable Kafka consumer (for Atlas `JobReadyEvent` routing by `executionDomain`):
```bash
MAINFRAME_KAFKA_ENABLED=true ATLAS_KAFKA_BOOTSTRAP=localhost:9092 mvn spring-boot:run
```

### Topology B: Dedicated Sidecar Agent per LPAR
Run one agent per LPAR (each pinned to one LPAR and using its own Kafka consumer group):

```bash
SERVER_PORT=9081 ATLAS_AGENT_LPAR_ID=prod ATLAS_AGENT_GROUP_ID=mainframe-agent-prod MAINFRAME_KAFKA_ENABLED=true mvn spring-boot:run
SERVER_PORT=9082 ATLAS_AGENT_LPAR_ID=uat  ATLAS_AGENT_GROUP_ID=mainframe-agent-uat  MAINFRAME_KAFKA_ENABLED=true mvn spring-boot:run
SERVER_PORT=9083 ATLAS_AGENT_LPAR_ID=batch ATLAS_AGENT_GROUP_ID=mainframe-agent-batch MAINFRAME_KAFKA_ENABLED=true mvn spring-boot:run
```

---

## Step 4: Control LPARs & Run JCL Jobs from Outside

- **Check LPARs & active backends:**
  ```bash
  curl -s http://localhost:9080/api/lpars | jq
  ```

- **Submit JCL job with fire-and-forget push webhook (returns immediately, pushes result on termination):**
  ```bash
  curl -s -X POST http://localhost:9080/api/lpars/prod/jobs \
    -H "Content-Type: application/json" \
    -d '{"jobName":"PAY001","template":"echo-message","params":{"MESSAGE":"HELLO PROD LPAR"},"callbackUrl":"http://localhost:9999/job-done"}'
  ```

- **Submit raw JCL and wait for completion:**
  ```bash
  curl -s -X POST "http://localhost:9080/api/lpars/uat/jobs/raw?wait=true" \
    -H "Content-Type: text/plain" \
    --data-binary @mainframe/templates/jcl/verify-lpar.jcl
  ```

- **Fetch live job status (`INPUT`, `ACTIVE`, `OUTPUT`, `SUCCEEDED`, `FAILED`, `retcode`):**
  ```bash
  curl -s http://localhost:9080/api/lpars/prod/jobs/<trackingIdOrJobIdOrJobName>
  ```

- **Fetch full SYSOUT spool output:**
  ```bash
  curl -s http://localhost:9080/api/lpars/prod/jobs/<trackingIdOrJobIdOrJobName>/output
  ```

- **List jobs on an LPAR:**
  ```bash
  curl -s "http://localhost:9080/api/lpars/prod/jobs?prefix=*"
  ```

- **Run an MVS/JES2 console command inside an LPAR:**
  ```bash
  curl -s -X POST http://localhost:9080/api/lpars/prod/console \
    -H "Content-Type: application/json" \
    -d '{"command":"$DA"}'
  ```
