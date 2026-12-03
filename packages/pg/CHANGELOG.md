# @sinvaljs/pg

## 0.2.0

### Patch Changes

- 8b308b8: Fix: on a new outbox, the first relay to become leader started from the snapshot current at that
  moment, so it skipped hints committed before it ran, including hints for clients that had
  already connected to a hub whose relay was not yet leader. `ensureSinvalSchema` now records the
  snapshot at which the outbox was created, and the first leader starts there. Existing schemas
  get it the next time `ensureSinvalSchema` runs, if no relay has run yet.
- @sinvaljs/core@0.2.0
