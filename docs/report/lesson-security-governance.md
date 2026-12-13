# Lesson 10: Who may write to MongoDB

Topic: Security & Governance. Evidence: [k3s deployment](../deploy_k3s.md), [serving and analytics guide](../serving_analytics_guide.md#monitoring-security-and-recovery-application-side).

## Problem Description

- **Context.** The serving layer holds every published visit and decides which result users see.
- **Challenges.** Dashboard users must be able to read results but never change them. Only the importer may publish, and every publication must be traceable to its input. Passwords must never appear in the repository, in logs or in process listings.
- **System impact.** The first version ran MongoDB on the loopback interface without authentication. Any local process could write, so "the dashboard is read-only" was only a promise in our code.

## Approaches Tried

| Approach | Trade-off and result |
|---|---|
| MongoDB without authentication, bound to 127.0.0.1 | Simple, but nothing beyond the code stopped a write |
| `read_only=True` in the application | A promise of the code, not a permission; a bug or a leaked connection string could still write |
| Passwords passed to `kubectl create secret` as arguments | Visible in the process list and in a traced shell while the command runs |

## Final Solution

**Access control in the database.** On k3s, MongoDB runs with authentication and three users: `admin` for administration, `harbortrace_writer` (`readWrite`) for the importer, and `harbortrace_reader` (`read`) for the dashboard and analytics. On the deployment, the reader got code 13 (unauthorized) for a row update, an index creation and a collection creation. The writer was refused on `admin.system.users`, and an anonymous read was refused.

**Least privilege elsewhere.** The dashboard pod mounts the token of its own service account, which can get and list cluster nodes and list pods only in the `harbortrace` namespace for `/cluster`. Spark jobs are submitted with a two-hour token of a service account limited to pods, services and config maps in the `harbortrace` namespace.

**Secrets.** Passwords are generated once into `data/k3s/credentials.env` (mode 600, never committed). The deploy script passes them to Kubernetes through standard input with shell tracing off, and it refuses to redeploy if the local file and the existing Secret differ.

**Audit and lineage.** Every publication step is appended to an `audit_log` collection. The generation ID uses the first 24 hex digits of the digest of `"generation"`, the run ID and the visits hash. Visits record their rule version. Manifests record input hashes and the code revision. Any number on the dashboard can therefore be traced back to an engine run, a rule version and pinned source files. The dashboard accepts only GET requests and sends `Content-Security-Policy`, `nosniff` and `no-store` headers.

## Key Takeaways

- **Access control.** Put the permission in the database, not in the application. The reader account makes "the dashboard cannot write" true even when the code is wrong. Test denial, not just access.
- **Encryption.** Not done, and stated. MongoDB, Kafka and the dashboard use plain connections, Kubernetes Secrets are not encrypted at rest in default k3s, and backups must be kept on encrypted storage.
- **Audit logging.** Deterministic IDs, rule versions and source hashes connect each published number to its inputs. The audit log can be altered by anyone with write rights, so it is not tamper-proof.
- **Compliance.** The input is public NOAA and USACE data, and the only identifier is the vessel MMSI, already public. The dashboard labels results as observed presence, not verified port calls.
