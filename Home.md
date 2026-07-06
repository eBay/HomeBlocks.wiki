# HomeBlocks Wiki

Engineering notes for [HomeBlocks](https://github.com/eBay/HomeBlocks) — a crash-consistent block-volume store
built on [HomeStore](https://github.com/eBay/HomeStore).

## Pages

- **[[CRAFT Design|CRAFT-Design]]** — the replication protocol for single-writer block volumes
  (store-agnostic): how the data path (clients broadcast writes directly to all replicas) is split from the
  consensus path (RAFT only for login and recovery watermarks), and the durability / read-LSN / thin /
  reconfiguration design and why it is correct. Includes login, catch-up, and read-protection sequence diagrams
  and the settled design decisions.

- **[[CRAFT on HomeBlocks|CRAFT-on-HomeBlocks]]** — the HomeStore-backed implementation of CRAFT: the component
  map, journal backing (write-once-by-reference, thin zero-writes), durability verification against the logstore,
  the reconfiguration mechanics (member replace / snapshot / checkpoint), and the S1–S10 work breakdown.

- **[[Folly to Coroutine Migration|Folly-to-Coroutine-Migration]]** — for engineers who know the old Folly-future
  architecture: how the I/O path works on the new C++23 `sisl::async` coroutine ("v8") stack, focused on the two
  things that actually changed how you write code — the **heap/allocation model** and the **threading/affinity
  model**.

- **[[Coroutines as State Machines|Coroutines-as-State-Machines]]** — the mental model underneath the migration:
  what the compiler lowers a `co_await` function into (frame + state-machine `resume()`), and how that differs
  from a stackful `folly::fibers` task. Read it if the frame/continuation/thread-hop mechanics feel like magic.

- **[[Coroutines vs Callbacks|Coroutines-vs-Callbacks]]** — why the `.thenValue` → `co_await` lift is *more
  correct*, not just prettier: which bug classes coroutines delete by construction (lifetime, type, exactly-once,
  error propagation, RAII across the await), and which they pointedly **don't** (shared-state, affinity — where
  our real bugs live). Read it if "same thing, nicer syntax" feels too glib.

_(Start here if you're picking up HomeBlocks/HomeStore after the v8 coroutine migration.)_
