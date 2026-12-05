# Lesson: Security & Governance

Author: Nguyen Quang Huy (serving and analytics). Drafted by Nguyen Xuan Khai from the serving evidence. Evidence: [k3s deployment](../deploy_k3s.md), [serving and analytics guide](../serving_analytics_guide.md#monitoring-security-and-recovery-application-side), [serving evidence](../serving_evidence.md).

## Problem Description

The serving layer holds every published visit and decides which result users see. Three things must hold:

- users of the dashboard can read results but never change them;
- only the importer can publish, and every publication is traceable to its input;
- passwords never appear in the repository, in logs or in process listings.

The lecturer's subtopics are access control, encryption, audit logging and compliance. Our first version ran MongoDB on the loopback interface without authentication. It relied on the application to behave, which is not access control.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| MongoDB without authentication, bound to 127.0.0.1 (week 6) | Simple for development. Any local process could write, and nothing beyond the code stopped the dashboard from changing data |
| `connect(..., read_only=True)` in the application | Disables retryable writes, but it is a promise of the code, not a permission. A bug or a stolen connection string could still write |
| Optional bearer token for the dashboard (`HARBORTRACE_DASHBOARD_TOKEN`, compared in constant time) | Protects pages and APIs when set, but access is open when it is not set. `/healthz` stays open for probes |
| Passwords passed to `kubectl create secret` as command-line literals | Visible in the process list and in a traced shell (`set -x`) while the command runs |

## Final Solution

**Access control in the database.** On k3s, MongoDB runs with authentication, and the deploy script creates three users:

| User | Role | Used by |
|---|---|---|
| `admin` | root, database `admin` | administration only |
| `harbortrace_writer` | `readWrite` on `harbortrace` | the importer |
| `harbortrace_reader` | `read` on `harbortrace` | the dashboard and analytics |

Tested on the deployment, the reader got code 13 (unauthorized) for a row update, an index creation and a collection creation. The writer was refused on `admin.system.users`, and an anonymous read was refused. The deployed access test passed again on 5 December (2 tests), and on 3 December a write by the reader was refused with code 13.

**Least privilege elsewhere.**

- The dashboard pod has no Kubernetes service-account token (`automountServiceAccountToken: false`). It mounts only its own code, read-only.
- MongoDB's readiness probe authenticates as the reader.
- Spark jobs are submitted with a two-hour token of a service account limited to pods, services and config maps in the `harbortrace` namespace.

**Secrets.**

- Passwords are generated once into `data/k3s/credentials.env` (mode 600, directory mode 700, never committed).
- The deploy script passes them to Kubernetes through standard input, and turns shell tracing off first.
- It refuses to redeploy when the local file and the existing Secret differ, so a lost file cannot silently create users that do not match the database.

**Web hardening.** The dashboard accepts only GET and escapes all output. It sends `Content-Security-Policy`, `nosniff` and `no-store` headers.

**Audit and lineage.**

- Every publication step is appended to the `audit_log` collection and written as a JSON log line: loading, completion, activation, rollback, failure and drop.
- A generation ID is `SHA256(run_id, visits_sha256)`. Every visit records its `rule_version`, and the artifact manifest records its input hashes and code revision.
- Any number on the dashboard can therefore be traced back to an engine run, a rule version and pinned source files.

**Compliance.** The input is the public NOAA AIS archive and the public USACE port layer. The only identifier is the vessel MMSI, already published in the source. The system adds no personal data. The dashboard labels results as observed presence, not verified port calls, so the data is not over-claimed.

**Encryption: not done, and stated.**

- MongoDB, Kafka and the dashboard use plain connections (no TLS). Their node ports listen only on the node.
- Kubernetes Secrets are base64-encoded, not encrypted at rest in default k3s.
- Backup archives are compressed BSON with a mode-600 manifest, but not encrypted; they must be stored on encrypted storage.

## Key Takeaways

- **Put the permission in the database, not in the application.** The reader account makes "the dashboard cannot write" true even when the code is wrong.
- **Test denial, not just access.** Each role was checked by trying what it must not do and expecting code 13.
- **Keep secrets out of arguments and traces.** Pass them through standard input and fail on mismatch instead of overwriting.
- **Lineage makes audit useful.** Deterministic IDs, rule versions and source hashes connect each published number to its inputs.
- **Limits.** There is no TLS and no encryption at rest. The audit log can be altered by anyone with write rights, so it is not tamper-proof. There is no compliance review beyond public-data use.
