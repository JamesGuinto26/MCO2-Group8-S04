# Recovery demo

Run `database/recovery.sql` on Hera, Artemis, and Athena after the railway schema is installed. The script adds the recovery tables and leaves the railway records intact. Configure the same `RECOVERY_DEMO_TOKEN` on every backend serving the demo, then restart those backends before running a scenario. The existing `HERA_DB_*`, `ARTEMIS_DB_*`, and `ATHENA_DB_*` settings supply the database connections. Keep the token in the backend environment and enter it in the Recovery tab when operating the demo.

The demo simulates one node's railway data becoming unavailable. Hera's control table remains reachable to coordinate the switchover. The surviving node commits each write alongside its journal entry. Returns from an outage go through replay and verification before the replica serves reads again. Source data and the journal live on the writing node. Restarting the backend leaves pending work in MySQL.

When the frontend and API have different origins, set `VITE_API_BASE_URL` to the API origin before building the client. Vite's local dev server proxies `/api` to port `5000` by default.

In **Failure & Recovery**, choose the node to simulate, then update a disposable test stop. The pending write shows its source, target, and operation ID. Use **Replay one write** to stop after one verified entry, or **Replay batch** to apply up to 100. Use **Inspect replicas** to compare the resulting values.

To run three attempts at each recovery scenario, set `RECOVERY_DEMO_TOKEN` in your test shell and run from the repository root. Supply the URL of a demo API and replace the example IDs with disposable, seeded records.

```powershell
node server/test/recoveryScenarios.js --base-url 'https://your-demo-host' --artemis-stop-id 900001 --athena-stop-id 900002 --confirm-fixtures
```

The runner emits JSON lines and restores its fixture values after successful replay. If a run stops early, open the Recovery tab to inspect the current state and finish any replay before rerunning.

## Database connection behavior

Pools retire free connections after 60 seconds of idle time and limit both connections and queued requests. A normal checkout has a four-second deadline. Most SQL commands have a 15-second deadline, and recovery status and health probes use three-second deadlines. A timed-out connection is removed from the pool. The backend retries selected read-only probes and recovery-state setup once after a transient connection failure. A write or commit is attempted once and its outcome is resolved through the existing journal when possible.

## CCS Cloud deployment checklist

- Run `npm ci` and `npm test` from the server directory. Run `npm ci`, `npm run build`, and `npm run lint` from the client directory. Serve the built client through the configured API origin or reverse proxy.
- Verify that Hera, Artemis, and Athena are distinct MySQL instances, the recovery migration is present, and the application account can read and write the required tables. Use the same release and recovery token on every demo backend. Set `NODE_NAME` for each site's backend and store connection settings in its environment.
- Start one managed Express process per API port. Verify that `/api/health` reports all three database nodes online at `REPEATABLE READ` and `/api/recovery/status` reports `HEALTHY`, recovery enabled, and an empty pending queue.
- From this repository's root on Windows, run the read-only stability suite against a local API that uses CCS Cloud. It covers sequential reads, concurrent bursts, and two 235-second idle intervals.

  ```powershell
  node server/test/backendStability.cjs test-results/ccs-stability 5000
  ```

- Run the integration suite in an approved test window with distinct, unused stop IDs. It creates and removes only those two disposable records. The suite checks both replica directions, replay retries, all three concurrency cases, additional isolation levels, and rejected inputs.

  ```powershell
  node server/test/cloudIntegration.cjs --port 5000 --artemis-stop-id 92026120101 --athena-stop-id 92026120102 --confirm-fixtures
  ```

- Retain the test artifacts locally and verify all nodes are healthy with zero pending operations when the run ends. The approved demo simulates data-plane failures. It still needs Hera's control connection for coordination during a simulated Hera outage.
