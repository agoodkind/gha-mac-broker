# Runner Slots

Each VM prepares `jobs_per_vm` runner slots during warmup. Jobs reuse runner files and temporary directories within each slot. GitHub issues a fresh registration for every job.

A single slot uses the login user's home for signing. On VMs with multiple slots, each slot uses a separate `HOME` and `TMPDIR`. The guest agent resets each slot's signing keychain before every launch.

The whole virtual machine is the reset boundary. Recycling after `MaxBind`, `MaxAge`, or a `jobs_per_vm` change re-clones the virtual machine from the golden image and wipes all slot state. The broker does not reset slots between jobs.

Jobs in the same slot share accumulated caches and leftover state, as they do on a persistent self-hosted runner. This is acceptable because the runners serve private, trusted repositories. A job that needs a clean work tree relies on `actions/checkout` rather than a broker-level scrub.

The broker does not scrub a slot's `HOME` between jobs because the scrub failed on read-only Go module caches and does not match GitHub's self-hosted runner model.
