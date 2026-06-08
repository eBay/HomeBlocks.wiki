# Coroutines as State Machines (and how Fibers differ)

A companion to [[Folly to Coroutine Migration|Folly-to-Coroutine-Migration]]. That page tells you *what*
changed; this one gives you the model *underneath* it — what the compiler actually does to a `co_await`
function — so the two things that page cares about, the **heap frame** (allocation) and the **resume**
(threading), stop being magic. If you've used `folly::fibers`, the last section maps it onto the same vocabulary
so you can see exactly where coroutines and fibers diverge.

## The one rule that explains everything

A C++ coroutine is **stackless**. The compiler cuts the function apart at every `co_await` and rewrites it as a
*state machine*: a struct holding your live locals plus a "where was I" index, and a `resume()` that jumps back
to the right spot. When a coroutine suspends, its stack frame is **gone** — the call stack unwinds back to
whoever resumed it. The only thing that survives is one heap allocation: **the coroutine frame.**

That single fact is the source of both pillars:

- the frame is what gets heap-allocated (Pillar 1), and
- `resume()` is just a function call, so it runs **on whatever thread calls it** (Pillar 2).

## A two-state example

One suspension point splits a coroutine into two states: *before* the await and *after* it.

```cpp
async_result<size_t> write_one(volume_handle vol, uint64_t addr, sg_list sgs) {
    auto r = co_await async_write(vol, addr, std::move(sgs));   // the only suspension point
    co_return r ? r.value() : -EIO;
}
```

## What the compiler lowers it to

A faithful sketch — not literal output (real frames also carry `initial`/`final_suspend`, a destroy path, and
HALO may elide the `new`) — but every moving part is here:

```cpp
// (1) THE FRAME — heap-allocated; outlives every suspension.
//     Every local live across a co_await becomes a MEMBER, not a stack variable.
struct write_one$frame {
    int                     state = 0;       // "where was I" — the resume index
    promise_type            promise;         // owns the eventual result<size_t>
    std::coroutine_handle<> continuation{};  // who resumes when WE finish (set by our awaiter)

    volume_handle  vol;                       // params + live locals, spilled onto the frame
    uint64_t       addr;
    sg_list        sgs;
    write_awaiter  awaiter;                   // the sub-op we're suspended on
    result<size_t> r;
};

// (2) THE RAMP — the function you actually call. Allocates the frame, copies args in,
//     hands back the lazy task. It does NOT run the body.
async_result<size_t> write_one(volume_handle vol, uint64_t addr, sg_list sgs) {
    auto* f   = new write_one$frame{.vol = vol, .addr = addr, .sgs = std::move(sgs)};
    auto  ret = f->promise.get_return_object();   // the [[nodiscard]] task handed to the caller
    // sisl::async tasks are LAZY: initial_suspend() == suspend_always, so we return here without
    // executing. state 0 runs on the FIRST resume() — i.e. when the caller co_awaits `ret`.
    return ret;                                   // (an *eager* coroutine would resume(f) right now)
}

// (3) THE BODY — turned inside-out into a resumable switch. resume() re-enters HERE.
void write_one$resume(write_one$frame* f) {
    auto self = std::coroutine_handle<promise_type>::from_promise(f->promise);
    switch (f->state) {
    case 0:
        f->awaiter = async_write(f->vol, f->addr, std::move(f->sgs));
        f->state = 1;                             // ← set the REENTRY POINT *before* suspending
        if (!f->awaiter.await_ready()) {
            f->awaiter.await_suspend(self);       // give the sub-op OUR handle as ITS continuation
            return;                               // ★ SUSPEND: unwind to the caller/reactor.
                                                  //   the C stack is gone; only *f survives.
        }
        [[fallthrough]];                          // ready-already fast path: never left the thread
    case 1:                                       // ★ the COMPLETING THREAD re-enters here via resume()
        f->r = f->awaiter.await_resume();         // ← FRAME RELOAD: read locals back off *f
        f->promise.return_value(f->r ? f->r.value() : -EIO);
        auto k = f->continuation;                 // whoever awaited us
        delete f;                                 // frame + its locals freed
        if (k) k.resume();                        // ← CONTINUATION runs — ON THIS THREAD
        return;
    }
}
```

The three things to walk away with (marked ★ / ← above):

1. **The state-machine jump to the reentry point.** `f->state = 1` is set *before* the suspend, so the next
   `resume()` falls through the `switch` straight to the line after the `co_await`. That's "jump back to where
   I was."
2. **The frame reload.** Locals don't survive on the stack across a suspend — the stack is gone. They live on
   `*f`, and resume reads them back (`f->awaiter.await_resume()`, `f->r`). This is *why* the migration page keeps
   saying **"anything referenced across a `co_await` must live on the frame or the heap."** The compiler spills
   the locals it can see onto `*f` for you — but a reference into a dead temporary's scope is on you (that's the
   `sgs_keepalive` heap-own in the read fan-out).
3. **The continuation.** `await_suspend(self)` hands our handle to the sub-op as *its* continuation; when the
   sub-op finishes it calls `self.resume()` → us at state 1 → we finish and call *our* continuation `k.resume()`.
   A chain of "when you're done, call me." And because `k.resume()` is an ordinary call, the continuation runs
   **on the thread that completed the sub-op** — no executor, no hand-off. That is sisl::async's sticky affinity,
   and it's why a write that completes on the commit reactor *finishes* on the commit reactor.

## The same idea as a Folly fiber

A `folly::fibers` task reaches the same place — linear code that suspends mid-function and resumes later with
locals intact — by the **opposite** mechanism: it is **stackful.**

```cpp
folly::fibers::FiberManager& fm = ...;             // runs on an EventBase
fm.addTask([vol, addr, sgs] {                      // runs on a fiber with ITS OWN stack (~256 KiB)
    folly::fibers::Baton baton;
    size_t r{};
    start_async_write(vol, addr, sgs, [&](size_t n){ r = n; baton.post(); });
    baton.wait();      // ★ SUSPEND: jump_fcontext saves SP + callee regs and switches back to the
                       //   FiberManager loop. The fiber's WHOLE stack is left frozen in place.
    use(r);            // ★ RESUME: baton.post() marks the fiber ready; the loop jump_fcontext's back —
                       //   restoring SP + regs — and execution continues here, the entire stack intact.
});
```

There is **no compiler transform and no per-suspend frame struct.** The "state" is the entire native stack —
all locals *and the whole chain of nested calls beneath you* — preserved byte-for-byte. Suspend/resume is a
register + stack-pointer swap (`boost::context::jump_fcontext`); a `FiberManager` is the runtime that owns the
ready/blocked fibers and their stacks.

The consequence that matters: because the whole stack is preserved, a fiber can suspend **from any call depth** —
even inside a plain function, or third-party code, that has no idea fibers exist. A coroutine can only suspend at
*its own* `co_await`s; a normal function it calls cannot yield. Fibers buy that flexibility with a **full stack
per in-flight task** — reserved up front, fixed-size: memory-heavy at high concurrency, and a stack-overflow
risk if you under-size it.

## Side by side

| | C++ coroutine (`sisl::async`) | Folly fiber |
|---|---|---|
| Stack model | **Stackless** — one heap *frame* of live locals | **Stackful** — a full native stack per task |
| Preserved across suspend | Just the spilled locals on `*frame` | The entire stack (all locals + nested calls) |
| Suspend transform | Compiler-generated state machine (`switch`) | None — runtime register/SP swap (`jump_fcontext`) |
| Where can you suspend? | Only at this coroutine's own `co_await` | Anywhere, at any call depth |
| Resume is… | A call that jumps to the reentry state | Restore registers + switch stacks |
| Cost per in-flight op | One right-sized frame (tens–hundreds of bytes) | One reserved stack (~256 KiB default) |
| Scheduler | None — the awaiter chain *is* the schedule | A `FiberManager` runtime |
| Thread on resume | Whatever thread calls `resume()` (sticky affinity) | Whatever thread runs the FiberManager loop |

That bottom-left-vs-right is the allocation story (Pillar 1) in miniature: the migration swapped *"a full fiber
stack, or a heap `Future` `Core` per `.thenValue`"* for *"a right-sized coroutine frame per coroutine in the
chain."*

## Back to HomeBlocks

Re-read the [[Folly to Coroutine Migration|Folly-to-Coroutine-Migration]] write path with this in hand and it
decodes cleanly:

- `co_await rd()->async_write(...)` — a frame is allocated; this is one suspension index; it usually resumes on
  the issuing reactor (the io_uring CQE lands there).
- `co_await req->promise_` — the frame parks; `on_write` on the commit thread calls the continuation's
  `resume()`; per rule (3), the rest of `volume::write` runs **on the commit thread**.
- the per-sub-read `sg_list` kept alive in `sgs_keepalive` — a local the compiler *can't* keep on the frame for
  you (it's captured by-reference into a lazily-run task), so you heap-own it explicitly.
