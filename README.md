  # queng
  
  A job queue engine, backed by PostgreSQL and Redis.
  
  PostgreSQL is the source of truth. Every job is persisted there with its full history, retry count, and error messages. Redis is used as the priority queue. Workers pop job IDs from a sorted set and fetch the full record from Postgres to process.
  
  ---
  
  ## Content
  
  - [How it works](#how-it-works)
  - [Quick start](#quick-start)
  - [Enqueuing jobs](#enqueuing-jobs)
  - [Inspecting jobs](#inspecting-jobs)
  - [Cancelling jobs](#cancelling-jobs)
  - [Dead jobs](#dead-jobs) 
  - [Updating Priority](#updating-priority)
  - [Config](#config)
  - [Job lifecycle](#job-lifecycle)
  - [Running tests](#running-tests)
  
  ## How it works
  
  The engine has three components running concurrently once `Start` is called.
  
  The **worker pool** pops job IDs from a Redis sorted set, retrieves the full job record from Postgres, processes the job by sending the payload to the callback url, then updates the job status. Failed jobs with retries remaining are re-queued with exponential backoff. Failed jobs with no retries left are marked dead.
  
  The **scheduler** ticks every 5 seconds and queries Postgres for scheduled or failed jobs whose time have arrived, enqueueing them IDs back into Redis.
  
  The **stale reaper** ticks every minute and resets any job stuck in the `running` state longer than `JobTimeout`. This is for workers that crashed mid-job.
  
  ---
  
  ## Quick start
  
  Add connection string for Postgres DB to .env. A sample is provided in `.env.example`.
  
  `Start` blocks until the current context is cancelled. On SIGINT or SIGTERM the context is cancelled, workers finish their current jobs, and `Start` returns.
  
  The call order is: `New` -> `Connect` -> `Start`. `Connect` must be called before `Start`. This requires an open database and Redis connection. Then the endpoints registered by the handlers can be used.
  
  ---
  
  ## Enqueuing jobs
  
  Jobs are enqueued by calling the `POST /jobs` endpoint.
  Example request:
  ```json
  {
    "job_type": "test job type",
    "payload": "sample payload",
    "callback_url": "https://sample-callback_url",
    "max_retries": 3,
    "priority": 1, // this has a default value of 0 and the request can be sent without it
    "scheduled_at": "2026-05-11T10:00:00Z"
  }
  ```
  
  Example 200 response:
  ```json
  {
    "job_id": "{id}"
  }
  ```
  
  ---
  
  ## Inspecting jobs
  
  Jobs are inspected through the `GET /jobs/{id}` endpoint.
  
  Example 200 response:
  ```json
  {
    "id": "id",
    "status": "dead",
    "job_type": " job type",
    "priority": 1,
    "payload": "sample payload",
    "callback_url": "https://sample-callback_url",
    "timeout": 30000000000,
    "retry_count": 2,
    "max_retries": 2,
    "error_message": null,
    "created_at": "2026-05-10T13:02:53.429459+01:00",
    "updated_at": "2026-05-10T13:03:14.116994+01:00",
    "deleted_at": null,
    "completed_at": null,
    "scheduled_at": "2026-05-10T13:03:06.897378+01:00",
    "locked_at": null,
    "locked_by": ""
  }
  ```
  
  ---
  
  ## Cancelling jobs
  
  Jobs are cancelled through the `DELETE /jobs/{id}` endpoint. 
  
  ---
  
  ## Dead jobs
  Dead jobs are retrieved through the `GET /jobs/dead` endpoint. An array of all dead jobs is returned.
  
  ---

  ## Updating Priority
  Job priorities are updated through the `PATCH /jobs/{id}/priority` endpoint. Example request:
  ```json
  {
    "priority": 10
  }
  ```

  Example 200 response with the updated priority:
  ```json
  {
    "id": "id",
    "status": "dead",
    "job_type": " job type",
    "priority": 10, // updated priority
    "payload": "sample payload",
    "callback_url": "https://sample-callback_url",
    "timeout": 30000000000,
    "retry_count": 2,
    "max_retries": 2,
    "error_message": null,
    "created_at": "2026-05-10T13:02:53.429459+01:00",
    "updated_at": "2026-05-10T13:03:14.116994+01:00",
    "deleted_at": null,
    "completed_at": null,
    "scheduled_at": "2026-05-10T13:03:06.897378+01:00",
    "locked_at": null,
    "locked_by": ""
  }
  ```
  
  ## Config
  
  ```go
  type Config struct {
  	// postgres connection string. required
  	DSN string
  
  	// default: "localhost:6379"
  	RedisAddr string
  
  	// default: ""
  	RedisPassword string
  
  	// default: 5
  	Workers int
  
  	Logger *log.Logger
  
  	// duration after which a job is considered stale and can be retried
  	// default: 5 minutes
  	JobTimeout time.Duration
  
  	// redis key for the job queue
  	// default: qeng:default
  	QueueName string
  
  	// max number of open db connections
  	// default: 25
  	MaxOpenConns int
  
  	// max number of idle db connections
  	// default: 25
  	MaxIdleConns int
  
  	// max lifetime of a db connection
  	// default: 5 minutes
  	ConnMaxLifetime time.Duration
  }
  ```
  
  All fields have defaults. With the defaults, the config connects to a local Postgres and Redis instance with 5 workers, sets the `JobTimeout` to 5 minutes, and the `QueueName` to `qeng:default`.
  
  ---
  
  ## Job lifecycle
  
  ```
  pending
    |-- (scheduler promotes to Redis when scheduled_at time is reached)
    |
    `-- running
            |
            |-- completed       endpoint returns 200
            |
            |-- failed          endpoint returns error, retries remain
            |      `-- re-enqueued with exponential backoff (1s, 2s, 4s, ...)
            |
            |-- dead            no retries left
            |
            `-- cancelled       CancelJob was called before the job ran
  ```
  
  Failed jobs use exponential backoff between retries - a job that has failed once waits 1 second, twice waits 2 seconds, three times waits 4 seconds, and so on. The scheduler picks them back up when their `scheduled_at` arrives.
  
  Jobs table columns:
  
  | Column        | Description                                              |
  |---------------|----------------------------------------------------------|
  | id            | UUID, primary key                                        |
  | status        | pending, running, failed, completed, dead, cancelled     |
  | job_type      | type of job being processed                              |
  | priority      | higher score = picked up first                           |
  | payload       | arbitrary string passed to the handler                   |
  | callback_url  | where the job will be posted to                          |
  | timeout       | max time a job can run before being cancelled            |
  | retry_count   | number of attempts so far                                |
  | max_retries   | maximum retry attempts                                   |
  | error_message | last error returned by the job                           |
  | created_at    | time job was created                                     |
  | updated_at    | time job was modified                                    |
  | deleted_at    | time job was cancelled                                   |
  | completed_at  | when the job finished successfully                       |
  | scheduled_at  | when the job is suppposed to run                         |
  | locked_at     | when the worker locked it                                |
  | locked_by     | which worker is running it, e.g. worker-3                |
  
  
  ## Running tests
  Tests are located at `internal/api/handler_test.go` and `internal/queue/queue_test.go`. To run:
  
  ```bash
  go test ./...
  ```
  
  Integration tests require Postgres on 5432 and Redis on 6379. Without them integration tests are skipped.
