# Runner Pool

The broker keeps a small set of macOS virtual machines warm and hands each incoming CI job to one of them. A machine can serve more than one job at the same time. Each job gets a fresh, single-use GitHub runner registration, and the machine is reused across jobs. A slot's home directory persists across the jobs that run in it and resets only when the machine recycles (see [Runner Slots](../slots.md)).

## Warm Pool

The pool keeps `runner_count` Tart virtual machines booted from the golden image. Each machine exposes `jobs_per_vm` runner slots, so the total warm capacity is the number of machines multiplied by the slot count. A queued workflow job waits in the broker queue until an idle slot is available.

During warmup, the guest agent attempts a Homebrew update once per boot and prepares a runner directory for each slot. A failed update leaves Homebrew's refresh marker absent. If a runner copy fails, the VM cannot report ready.

The guest agent starts a runner only after the broker assigns a queued job to a slot. Restarting the broker lets it reconnect to running VMs.

## Capacity and Control

`GET /capacity` reports available capacity after accounting for queued jobs and reservations. When an authenticated request reserves capacity for a repository and workflow run, the broker starts registering a single-use GitHub runner in the background. A public probe cannot start registration.

The first matching job uses the prepared registration. If preparation fails or the reservation expires before dispatch, the broker registers a runner on demand. The broker removes unused registrations from GitHub on expiry or shutdown.

In the `runner startup` log, `jit_prepared` indicates whether the job used a reservation. The `jit_us` field measures how long dispatch waited for registration. The `runner registration prepared` log records the full preparation time in microseconds.

`GET /status` exposes the full pool snapshot and worker rows, so it requires the configured bearer token. `POST /webhook` accepts GitHub `workflow_job` deliveries only after the HMAC signature verifies, then enqueues matching queued jobs and cancels matching cancelled or skipped jobs.

## Live Config Reload

The daemon watches the config file and applies a valid reload after the file modification time stays stable across two polls. Timing knobs and `jobs_per_vm` apply without a process restart. A `jobs_per_vm` change marks an idle worker for replacement when its slot count differs, while a busy worker drains its current jobs before it recycles with the new slot count.

Changing `runner_count` or the base image requires a service restart. The reload path logs that requirement and keeps the running pool size and image until the process restarts.

## Slot Isolation

When one machine serves more than one job at once, the jobs share the same computer and the same user account, so without care they would fight over the same caches and working directories under the home folder. To prevent that, each slot has its own fixed home directory, and every job in a slot runs entirely inside it. Two slots on one machine never read or write the same files, so concurrent jobs cannot corrupt or delete what another is using.

During warmup, the guest agent seeds each new slot home with existing caches for dependencies, installed tools, and build intermediates. Later jobs reuse those files. CI restores the build toolchain separately for each job.

A machine configured to serve a single job runs in the machine's real home folder instead of a per-slot home, because that is where code signing resolves its identity. See [Signing on the pool](signing.md).

## Recycling Stuck or Finished Work

A runner registration serves exactly one job and then exits, so each job gets fresh runner credentials. The machine and its slot homes are reused across jobs, and a slot's files persist until the machine recycles. When a job is cancelled, skipped, or never picked up, the machine bound to it is recycled: it is torn down and replaced with a fresh warm one. Recycling waits for any job still running on that machine to finish first, and a machine is never recycled while it is actually working, even past a timeout, so live jobs are protected and only genuinely idle or stuck machines are reclaimed.

## Detecting a Stuck Machine

A machine can get stuck when it registers a runner for a job but never receives the work: it then sits marked busy with nothing actually running. The broker publishes each machine's live state, so this shows up as a machine that has been bound to a job for longer than the pickup window while reporting no active work. That signature is what the recycling path watches for, and it is the same state a captured stuck specimen shows.

## Detecting a Stalled Job

A live job can also stop making CPU progress while the runner process still exists. After the pickup timeout, the broker probes the slot's runner process tree and records when CPU activity stays below the stall threshold. Once that low-CPU window reaches `stall_timeout`, the broker logs a warning. The default timeout is ten minutes, and `stall_reap` is false by default, so a stalled active job is observed but not recycled unless the operator opts in.
