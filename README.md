# Gen3 workspace images

## RStudio activity reporting

The BioCore RStudio image exposes a Jupyter-compatible `GET /api/status`
response on port 8787 for the Hatchery reaper. `last_activity` is refreshed by:

- browser HTTP requests and client-to-server WebSocket traffic; and
- CPU-consuming processes owned by the RStudio user, including long-running R
  computations and terminal jobs.

Polling `/api/status` does not itself count as activity. RStudio Server listens
only on `127.0.0.1:8788`; the activity proxy owns the workspace service port.
The Kubernetes readiness path `/unsupported_browser.htm` is also excluded so
health probes cannot keep an otherwise idle workspace alive.

Run the proxy tests with:

```bash
python3 -m unittest discover -s tests -v
```

Hatchery termination removes the workspace pod and service. The per-user home
PVC is intentionally retained so a later workspace retains the user's data.

## Expected reaper behavior

Jupyter Server supplies `last_activity` natively from `/api/status`; it advances
for REST or kernel activity. RStudio Server Open Source has no equivalent HTTP
endpoint, so this image supplies the same contract at the workspace boundary.
The existing Hatchery reaper can consequently handle both workspace types
without an RStudio-specific branch.

The reaper runs on its configured CronJob schedule. Once `last_activity` is
older than `idleTimeoutSeconds`, it calls Hatchery's `POST /terminate`. Expect
termination no later than approximately one CronJob interval after the timeout.

## Staging validation and orphan review

After publishing the image, pin its immutable tag in the Hatchery RStudio
container configuration and temporarily use a short staging timeout:

1. Launch one Jupyter and one RStudio workspace and confirm both return HTTP 200
   from `/api/status` with a parseable `last_activity` value.
2. In RStudio, interact with the IDE and run a CPU-bound R command. Confirm
   `last_activity` advances and the reaper does not terminate the workspace.
3. Stop all activity for longer than the timeout plus one reaper interval.
   Confirm the reaper log reports termination and the workspace pod and service
   disappear.
4. Confirm the user's `hatchery-*-claim` PVC remains. This is persistent user
   storage, not an orphan; deleting it would discard workspace data.
5. Restore the normal timeout and repeat the idle check before production
   rollout.

Review existing resources before cleanup with:

```bash
kubectl -n <workspace-namespace> get pods,services,pvc \
  -o custom-columns='KIND:.kind,NAME:.metadata.name,USER:.metadata.annotations.gen3username,CREATED:.metadata.creationTimestamp'
kubectl -n <gen3-namespace> logs cronjob/hatchery-reaper --tail=-1
```

Only terminate running workspaces through Hatchery so it removes both pod and
service and performs its other bookkeeping. Treat a service without its matching
pod as orphaned. Retain home PVCs unless data deletion has been separately
approved.
