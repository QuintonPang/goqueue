# GoQueue

Apply `db/schema.sql` before starting the app or upgrading an existing database.

```sh
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f db/schema.sql
go test -race ./...
go run .
```

## Crash-safe job output

The worker stores the job's persisted payload in `job_outputs` before marking
the job complete. The primary key is the persisted job ID. PostgreSQL writes the
output and enforces uniqueness in one statement. If the worker stops after
committing the output, startup recovery can replay the job and finish its status
update using the same ID. Failed simulations produce no output.

The guarantee covers this PostgreSQL output for a single job ID. An external
effect would require the receiving service to enforce a stable idempotency key.
Separate HTTP submissions currently create separate job IDs.

## Fan-out and fan-in

Three workers receive from one shared job channel. Each sends one result after
processing a queued job, including retries. Results include job ID, worker ID,
confirmed terminal status, and any error. A persistence failure leaves the
status unconfirmed and the job eligible for recovery if it remains unfinished.

The collector runs concurrently with the workers and starts before startup
recovery. During shutdown, main closes the job channel after HTTP shutdown.
The workers drain jobs, then a coordinator waits for all workers and closes
the results channel. Main waits for the collector to finish before closing
the database. Results may arrive out of submission order.

```sh
go test -race -timeout 30s -v ./worker
```
