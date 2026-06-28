# Code Review Knowledge Base

A comprehensive, domain-agnostic knowledge base for reviewing code, synthesized from industry best practices (Google Engineering Practices, Atlassian, Linear, Stripe, Max Schneider, Microsoft, and established software engineering literature).

---

## Table of Contents

1. [Review Philosophy](#1-review-philosophy)
2. [Review Dimensions](#2-review-dimensions)
3. [Checklist by Category](#3-checklist-by-category)
4. [Concurrency Deep Dive](#4-concurrency-deep-dive)
5. [Resource Lifecycle Deep Dive](#5-resource-lifecycle-deep-dive)
6. [Error Handling Deep Dive](#6-error-handling-deep-dive)
7. [State Management & Invariants](#7-state-management--invariants)
8. [Anti-Patterns](#8-anti-patterns)
9. [Performance Review](#9-performance-review)
10. [Security Review](#10-security-review)
11. [Communication & Feedback](#11-communication--feedback)
12. [Review Process & Psychology](#12-review-process--psychology)
13. [Finding Classification](#13-finding-classification)
14. [Language-Specific: C# / .NET](#14-language-specific-c--net)
15. [Domain-Specific: Networking / I/O](#15-domain-specific-networking--io)
16. [References](#16-references)

---

## 1. Review Philosophy

### Core Principles

- **Correctness first.** Does the code do what it claims? Is the logic sound? Are all paths valid?
- **Understandability next.** Can someone else understand this without the author's help or extensive explanation?
- **Maintainability last.** Is it easy to change, extend, and debug?

### Reviewer Mindset

| Do | Don't |
|---|---|
| Read for understanding, not confirmation | Skim looking for typos |
| Ask "what if this fails?" | Assume the happy path |
| Consider the caller's perspective | Only think about the implementer |
| Trace every branch and edge case | Only review the obvious path |
| Question invariants and assumptions | Accept "it works locally" |
| Be constructive and specific | Be vague or personal |
| Verify against documented spec/contract | Assume intent matches behavior |

### What Code Review Is NOT

- **Not proofreading** — spelling and style belong to linters and formatters
- **Not line-by-line nitpicking** — focus on behavior, structure, and risk
- **Not a substitute for testing** — review and testing are complementary
- **Not code ownership** — review doesn't transfer blame; it's a safety net
- **Not style policing** — enforce conventions via automated tooling, not comments

### Library vs Application Code

Different standards apply depending on the code's audience:

| Aspect | Library Code | Application Code |
|---|---|---|
| Defensiveness | Maximum — callers are unknown | Contextual — known callers |
| Error handling | Exhaustive — all edge cases | Pragmatic — likely paths |
| API surface | Minimal, stable | Internal, flexible |
| Documentation | Public API, full contract | Internal, enough for maintainers |
| Performance | Measured, guaranteed | Good enough, profiled |
| Abstraction purity | High — no leakage | Lower — pragmatism wins |

Both categories must be free of "slop" — dead code, placeholder comments, and half-finished logic.

---

## 2. Review Dimensions

### 2.1 Correctness

**The code must be logically correct.**

- Are all code paths reachable and valid?
- Do invariants hold across all state transitions?
- Are edge cases handled (zero, null, empty, overflow, boundary)?
- Is error handling complete — no unhandled exception paths?
- Do public contracts match implementation behavior?

### 2.2 Thread Safety

**Concurrent access must be safe.**

- Are shared mutable state accesses synchronized?
- Are race conditions prevented (Toctou, read-modify-write, ABA)?
- Are locks held for the minimum necessary scope?
- Are there deadlock, livelock, or starvation risks?
- Does the code assume a single-threaded context where that's not guaranteed?

### 2.3 Resource Management

**Resources must be acquired and released correctly.**

- Are disposable objects properly disposed on all paths?
- Are there memory leaks (unreleased segments, handles, subscriptions)?
- Is cleanup idempotent and safe to call multiple times?
- Are in-flight operations handled during shutdown?
- Does the code use pools, caches, or arenas correctly?

### 2.4 API Design

**Public APIs must be clear and consistent.**

- Are method names descriptive and consistent with the surrounding API?
- Are parameter names clear and ordered logically?
- Is the API easy to use correctly, hard to use incorrectly?
- Are error codes, exceptions, and return types well-defined?
- Is the API surface minimal — no over-exposure of internals?

### 2.5 Architecture

**The overall design must be coherent.**

- Are layer boundaries respected — no cross-layer leaking?
- Are responsibilities well-separated (Single Responsibility)?
- Is there unnecessary coupling between modules?
- Does the design match the stated spec or intent?
- Are abstractions stable and inversion points well-placed?

### 2.6 Testability

**The code must be testable.**

- Are there enough tests for the risk level?
- Do tests cover happy path, edge cases, and error paths?
- Are tests testing behavior, not implementation details?
- Is the code structured for easy test injection (interfaces, factories)?
- Are integration tests present where unit tests can't reach?

### 2.7 Performance

**The code must be reasonably efficient.**

- Are there unnecessary allocations in hot paths?
- Are data structures appropriate for the access pattern?
- Is there unnecessary copying or boxing?
- Are cache-friendly patterns used for sequential data?
- Are async state machines avoiding unnecessary overhead?

### 2.8 Security

**The code must not introduce vulnerabilities.**

- Are inputs validated at boundaries?
- Are credentials, keys, and secrets handled safely?
- Is encryption used correctly (not homebrew)?
- Are there injection, overflow, or deserialization vulnerabilities?
- Does the principle of least privilege apply?

### 2.9 Documentation

**The code must be documented at appropriate levels.**

- Are public APIs documented with contract, parameters, and exceptions?
- Are complex behaviors explained with remarks or inline comments?
- Are examples or usage patterns provided for non-obvious APIs?
- Are stale comments removed (comments that describe a plan, not behavior)?
- Is the spec up-to-date with the implementation?

---

## 3. Checklist by Category

### 3.1 Code Structure & Organization

- [ ] Files organized by feature/layer, not by type
- [ ] Class responsibilities are clear (SRP)
- [ ] Methods are small and focused (≤ 50 lines ideally)
- [ ] Classes have a single, clear purpose
- [ ] Namespace/module hierarchy reflects the architecture
- [ ] No circular dependencies between modules

### 3.2 Naming

- [ ] Classes: noun phrases (`PacketRegistry`, `ConnectionManager`)
- [ ] Methods: verb phrases (`TryReserve`, `SendAsync`)
- [ ] Properties: noun phrases (`IsConnected`, `SegmentSize`)
- [ ] Booleans: `Is`/`Has`/`Can`/`Should` prefix
- [ ] Constants: descriptive, all-caps with underscores
- [ ] Avoid abbreviations (`conn` → `connection`, `mgr` → `manager`)
- [ ] Parameter names match intent, not type

### 3.3 Error Handling

- [ ] Every method that can fail has a clear failure mode
- [ ] Error codes are descriptive and actionable
- [ ] Exceptions are caught at the right level — not swallowed, not over-caught
- [ ] Error messages include context: what failed, why, and how to diagnose
- [ ] No empty `catch` blocks
- [ ] No swallowing exceptions without re-throwing or logging
- [ ] Failure paths are as tested as success paths

### 3.4 State Management

- [ ] State machines have clear, documented transitions
- [ ] Invalid state transitions are prevented at the type or guard level
- [ ] State is consistent after operations — partial updates don't persist on failure
- [ ] Guards prevent invalid operations (`ObjectDisposedException`, state checks)
- [ ] State changes are observable via events, callbacks, or state queries

### 3.5 Concurrency

- [ ] Shared mutable state is protected by locks, atomics, or isolation
- [ ] Lock ordering is consistent across all code paths (no deadlock)
- [ ] `volatile` used only for simple flags, not compound operations
- [ ] `Interlocked` used for atomic read-modify-write
- [ ] No race conditions in check-then-act sequences
- [ ] Thread-local state used where appropriate
- [ ] No deadlocks, livelocks, or unbounded retries

### 3.6 Memory & Resources

- [ ] `IDisposable` / equivalent pattern correctly implemented
- [ ] Unmanaged resources released on all paths including exceptions
- [ ] No memory leaks — pool usage has correct rent/release balance
- [ ] No double-free, use-after-dispose, or double-release
- [ ] Cleanup is idempotent — calling dispose twice is safe
- [ ] Resource exhaustion is handled gracefully

### 3.7 API Consistency

- [ ] Naming conventions consistent across all modules
- [ ] Error handling patterns consistent
- [ ] Event/callback signatures follow the same pattern
- [ ] Constructor requirements documented
- [ ] Method behavior is predictable — no hidden side effects

### 3.8 Spec Compliance

- [ ] Implementation matches the documented specification
- [ ] Edge cases from the spec are handled
- [ ] "What is not included" boundaries are respected
- [ ] Design principles stated in the spec are followed
- [ ] No undocumented behavior changes from the spec

---

## 4. Concurrency Deep Dive

Concurrency bugs are the most difficult to find, reproduce, and fix. This section expands on the checklist with practical patterns and pitfalls.

### 4.1 Shared Mutable State Protection

Any mutable state accessed from more than one thread requires synchronization. The protection strategy depends on the access pattern:

| Pattern | Strategy | When |
|---|---|---|
| Simple flag read/write | `volatile` / `Volatile.Read`/`Write` | One writer, many readers, no dependency |
| Atomic counter/increment | `Interlocked.Increment`, `CompareExchange` | Counters, single-flight gates |
| Compound read-modify-write | `lock` / `Mutex` | State machines, collection updates |
| Reader-heavy, writer-sparse | `ReaderWriterLockSlim` | Config, read-heavy caches |
| No sharing at all | Thread-local / message passing | Pipeline stages, producer-consumer |

**Anti-pattern:** Using `volatile` for anything other than simple flags. `volatile` does not make compound operations atomic.

### 4.2 Lock Ordering & Deadlock Prevention

Deadlock occurs when two threads each hold one lock and wait for the other. Prevention requires a consistent acquisition order.

**Rule:** Document the lock ordering and never acquire locks in a different order. If two components share locks, the ordering must be explicit.

**Detection during review:**
1. Identify all lock acquisition sites
2. Build a lock-ordering graph
3. Check for cycles — a cycle is a deadlock risk
4. Check for nested lock acquisition — the more nesting, the higher the risk

**Common cause of violation:** Callbacks and events. If a lock is held and an event fires that acquires another lock, the ordering may be reversed compared to a direct call.

### 4.3 Race Condition Categories

| Category | Description | Example |
|---|---|---|
| **Toctou** | Time-of-check-time-of-use: check then act with a gap | `if (foo != null) foo.Do()` — `foo` can become null between |
| **Read-Modify-Write** | Read a value, modify, write back — interrupted mid-sequence | `count++` is three operations, not one |
| **ABA** | Value changes from A to B back to A — compare-exchange succeeds incorrectly | Linked list node replaced with same-value node |
| **Publishing** | Object reference published before construction is complete | `static Instance = new Lazy<T>(factory)` without proper barriers |
| **Fence** | Memory ordering allows reordering across threads | Write-visible ordering in weak-memory architectures |

### 4.4 Volatile vs Interlocked vs Locks

When in doubt, use `lock`. Use `volatile` and `Interlocked` only when the access pattern justifies it:

- **`volatile`**: Guarantees visibility, not atomicity. Use for flags that are written once and read many times, or read/overwrite without dependency.
- **`Interlocked`**: Guarantees atomicity on single values. Use for counters, single-flight guards, and simple state flags with known transitions.
- **`lock`**: Guarantees mutual exclusion. Use for compound operations, collection access, and state machines.

### 4.5 Struct vs Class in Concurrent Collections

The choice between struct and class in concurrent data structures has critical consequences:

- **Struct in `ConcurrentDictionary<K, Struct>`**: Cannot be mutated in place via `foreach` or indexer reads. The indexer returns a copy. Use `TryUpdate` or a class wrapper.
- **Class in `ConcurrentDictionary`**: Dictionary operations on the reference are atomic, but mutating the object's fields is NOT protected by the dictionary. Field mutation still needs synchronization.
- **Removal race**: A callback may hold a reference to a removed entry. Operations on the entry succeed on the object but the dictionary no longer knows about it.

**Rule:** If you need to mutate values stored in a concurrent collection, use classes with explicit synchronization. If values are immutable after insertion, structs are fine.

### 4.6 Closure & Capture Hazards

Closures capture variables by reference, not by value. In callback-driven code, this creates subtle hazards:

- **Captured mutable state**: A callback captures a local variable that changes before the callback fires. The callback sees the changed value, not the value at capture time.
- **Captured loop variables**: In `for` loops with lambdas, all closures share the same variable. Classic gotcha: all closures see the final loop value.
- **Stale reference after removal**: A callback captures a peer/reference that's later removed from the collection. The object still exists (callback holds it), but the collection's state is stale.

**Mitigations:**
- Capture values, not references, when possible: `var id = peer.Id; callback = () => Lookup(id)`
- Use value types (structs) as capture targets to get by-value semantics
- Validate captured references at callback time — check the object is still registered
- Document callback lifecycle: what happens if the callback fires after disposal?

### 4.7 Channel / Message-Passing Patterns

Channels and message queues are an alternative to shared-state concurrency:

- **Single-writer, single-reader**: Safest pattern — no synchronization needed
- **Single-writer, multi-reader**: Requires coordination on consumption order
- **Multi-writer, single-reader**: Writers compete; use a bounded channel for backpressure
- **Completion vs cancellation**: Distinguish between "no more items" and "abort everything"
- **Drain order**: During shutdown, drain channels in reverse dependency order — downstream before upstream
- **Deadlock on full channel**: Writing to a bounded channel when full blocks. Never hold a lock while writing to a bounded channel.

### 4.8 Single-Flight / Double-Arm Prevention

Operations that can only run once at a time need a guard:

```
// Bad: check-then-act race
if (!isArmed) { isArmed = true; AsyncOp(); }

// Good: Interlocked.CompareExchange as atomic guard
if (Interlocked.CompareExchange(ref isArmed, 1, 0) == 0) { AsyncOp(); }

// Always reset the flag in ALL completion paths (success, failure, error)
```

**Review checklist for single-flight:**
1. Find all "arm" operations
2. Trace all possible completion paths
3. Verify the disarm flag is reset on every path
4. If any path is missing, the operation stalls permanently

---

## 5. Resource Lifecycle Deep Dive

Resource management is about more than `using` statements. It's about the complete lifecycle: acquisition, use, release, and the edge cases in between.

### 5.1 Rent/Release Semantics (Pools, Segments, Handles)

Memory pools and segment arenas follow a rent-release pattern. Every rent must have a corresponding release — exactly once.

**Review rules:**
1. **Every allocation path must release** — trace all branches (success, error, early-return)
2. **Release is idempotent** — releasing twice must not corrupt or leak
3. **Ownership must be explicit** — document who owns the resource at each stage
4. **Transfer must be tracked** — if ownership transfers (callback, channel, method param), both parties must agree on who releases

**Common leak sources:**
- Exception between rent and the release site
- Callback that receives ownership but doesn't release
- Early return in a multi-step process
- Re-queue path that forgets to release on failure

### 5.2 Dispose Patterns

Dispose must be safe, complete, and idempotent:

```
// Idempotent dispose pattern
public void Dispose()
{
    if (Interlocked.Exchange(ref _disposed, 1) != 0)
        return; // Already disposed, safe exit

    // Clean up resources...
}
```

**Review checklist:**
- [ ] Dispose is idempotent — calling twice is a no-op
- [ ] Dispose prevents further operations — methods throw or no-op after dispose
- [ ] Dispose releases all owned resources, not just some
- [ ] Dispose handles in-flight operations (cancels, waits, or ignores)
- [ ] Dispose does not block indefinitely
- [ ] Use-after-dispose is prevented by a guard or state check

### 5.3 Lifecycle Ordering

When multiple resources depend on each other, the order of disposal matters:

- **Dispose dependents first** — dispose children before parents
- **Dispose producers before consumers** — prevent write to disposed consumer
- **Dispose network resources last** — allow graceful shutdown of connections
- **Dispose timers first** — prevent callbacks after partial disposal

During review, trace the shutdown sequence. If resource A depends on B, and B is disposed first, A's cleanup may throw.

### 5.4 In-Flight Operations During Shutdown

The hardest lifecycle problem: an operation is running when dispose is called.

| Strategy | When | Risk |
|---|---|---|
| **Cancel and wait** | Short-lived ops, cancellation supported | Blocks dispose if cancel fails |
| **Cancel, don't wait** | Long-running ops, fire-and-forget | Operation may access disposed state |
| **Complete and dispose** | Idempotent ops, no state dependency | Operation succeeds on dead state |
| **Guard + no-op** | All ops check disposed flag before acting | Lowest risk, most code |

**Best practice:** Use a disposed guard that short-circuits in-flight operations. The operation checks the flag, sees disposed, and exits without touching state.

---

## 6. Error Handling Deep Dive

Error handling is not about catching exceptions — it's about containing failures and making them observable.

### 6.1 Callback Exception Containment

Callbacks (events, delegates, async handlers) execute in the library's code path. An unhandled exception in a callback can crash the library's internal flow.

**Rule:** Library code must wrap callback invocation in try/catch. Application code should make callbacks exception-safe.

**Review checklist:**
- [ ] Every callback invocation is wrapped in try/catch by the caller
- [ ] Callback exceptions don't prevent resource cleanup (segment release, re-arm)
- [ ] Callback exceptions are logged or observable — not swallowed silently
- [ ] Error callbacks receive context about what failed

### 6.2 Failure Mode Cataloging

For each component, enumerate the failure modes:

| Component | Failure Modes |
|---|---|
| **Connection** | Refused, reset, timeout, FIN, error |
| **Send** | Already in-flight, socket error, pool exhaustion |
| **Receive** | Already in-flight, partial read, invalid frame, disconnect |
| **Serialization** | Invalid data, unknown type, buffer overflow |
| **Pool** | Exhaustion, double-release, use-after-release |

For each mode, verify the code has a handling path. If a failure mode is missing, it's a gap.

### 6.3 Error Representation

Different domains call for different error representations:

| Approach | Best For | Tradeoff |
|---|---|---|
| **Exceptions** | Unexpected errors, fatal conditions | Control-flow abuse, performance cost |
| **Error codes** | Expected failures, high-frequency paths | Boilerplate, easy to ignore |
| **`Result<T>` / `TryX(out)`** | Expected failures with value on success | Verbose, explicit handling |
| **Callbacks** | Async failures, event-driven | Hard to compose, easy to forget |

**Consistency rule:** Within a module, use one pattern. Don't mix exceptions and error codes for the same class of error.

### 6.4 Defensive vs Trust-Based

Library code should be defensive — callers are unknown. Application code can trust known callers but should still guard against the most common mistakes.

- **Library:** Validate all inputs, throw on invalid state, document invariants
- **Application:** Assert on internal invariants, validate at external boundaries
- **Demo/Example:** Can be lighter on checks but must not teach bad habits

---

## 7. State Management & Invariants

State machines are everywhere — connection lifecycle, session states, operation phases. Review them carefully.

### 7.1 State Machine Transitions

**Document all transitions.** If a state machine has 5 states and 8 transitions, all 8 must be traceable in the code.

**Review checklist:**
- [ ] Every state has a clear meaning
- [ ] Invalid transitions are prevented (throw, no-op, or early return)
- [ ] State changes are observable — events or state queries
- [ ] Initial state is set at construction, not lazily
- [ ] Terminal states are reachable and documented

### 7.2 Count Invariant Maintenance

When a count or size property tracks a collection:

**Rule:** Increment and decrement must happen in the same critical section as the add/remove. Otherwise, the count drifts.

**Common failure:** The increment happens on one thread, the decrement on another, without synchronization — the count is wrong at some point.

### 7.3 Arm/Disarm Flag Correctness

Flags that track "an operation is in flight" must be:

1. **Set** before the operation begins
2. **Cleared** on every possible completion path (success, failure, error, cancel)
3. **Atomic** — setting/clearing must not race

Missing any of the three paths causes the operation to stall. Review every completion path.

### 7.4 Stale Reference Hazards

A reference held by a callback or closure may become stale:

- The object is removed from the collection but still referenced
- The object's state changes after the reference was captured
- The object is disposed but the callback hasn't fired

**Mitigation:** Validate the reference at use time — check registration, state, and disposed flag. Prefer ID-based lookup over reference capture.

---

## 8. Anti-Patterns

### 8.1 Logic Anti-Patterns

| Anti-Pattern | Description | Fix |
|---|---|---|
| **God Class** | One class does too much — multiple responsibilities in one type | Split by responsibility |
| **Feature Envy** | Method uses another class's data more than its own | Move method to the class it envies |
| **Switch Explosion** | Long switch on type — breaks Open/Closed | Use polymorphism or dispatch table |
| **Deep Nesting** | More than 3 levels of nesting — hard to follow | Early returns, extract methods |
| **Magic Numbers** | Unexplained constants — meaning is opaque | Named constants with explanation |
| **Primitive Obsession** | Business logic encoded in primitives (ints, strings) | Use domain types with validation |

### 8.2 Concurrency Anti-Patterns

| Anti-Pattern | Description | Fix |
|---|---|---|
| **Toctou** | Time-of-check-time-of-use race | Lock or atomically check-and-act |
| **Lock Contention** | Too many threads fighting one lock | Reduce critical section, partition |
| **Deadlock** | Two threads each hold one lock, wait for the other | Consistent lock ordering |
| **Livelock** | Two threads keep responding to each other, making no progress | Introduce asymmetry or backoff |
| **Shared State Race** | Two threads read/write without sync | Use locks, Interlocked, or volatile |
| **Callback Reentrancy** | Callback fires while the same method is executing | Guard against re-entrant invocation |

### 8.3 Resource Anti-Patterns

| Anti-Pattern | Description | Fix |
|---|---|---|
| **Leaked Disposable** | `IDisposable` not disposed on all paths | `using` or explicit dispose in all paths |
| **Double Dispose** | Disposing same object twice | Idempotent dispose with guard |
| **Use After Dispose** | Accessing disposed object | Guard with disposed flag |
| **Pool Leak** | Segment rented but not released | Track rentals, audit release paths |
| **Event Leak** | Subscriber not unsubscribed on dispose | Unsubscribe in dispose |
| **Timer Leak** | Timer not disposed, keeps process alive | Dispose timers promptly |

### 8.4 API Anti-Patterns

| Anti-Pattern | Description | Fix |
|---|---|---|
| **Surprising Behavior** | Method does something unexpected or undocumented | Rename, split, or document |
| **Parameter Explosion** | Too many parameters — order is ambiguous | Use options object or builder |
| **Inconsistent Naming** | Same concept, different names across the API | Standardize naming |
| **Leaky Abstraction** | Implementation details visible in the API | Hide details, provide cleaner interface |
| **Type Leakage** | Internal types exposed in public API | Return interfaces or DTOs |

### 8.5 Error Handling Anti-Patterns

| Anti-Pattern | Description | Fix |
|---|---|---|
| **Swallowed Exception** | `catch { }` — exception disappears with no trace | Log or re-throw |
| **Catch Everything** | `catch (Exception)` too broadly | Catch specific exception types |
| **Error Code Hell** | Every method returns error codes — caller must check all | Use exceptions or `Result<T>` |
| **Silent Failure** | Method returns default/null on error with no indication | Throw or use `TryX(out)` |
| **Exception as Control Flow** | Using exceptions for expected conditions | Use conditions or `TryX` |

### 8.6 Slop Detection

Slop is code that looks intentional but isn't — dead branches, placeholder code, and half-finished features.

| Pattern | What It Looks Like | Action |
|---|---|---|
| **Empty handlers** | `RegisterHandler<T>(id, _ => { })` — the handler does nothing | Remove or implement |
| **Unused fields** | Fields declared but never read | Remove or use |
| **Dead branches** | `if (condition) { Log(...) }` where condition is impossible | Document as defensive, or remove |
| **Placeholder code** | `// TODO: implement later` with a `break` or `return` | Implement or remove the stub |
| **Stale comments** | Comments describe what *should* happen, not what *does* | Update or remove |
| **Unused imports** | `using` directives for types not used | Remove |
| **Double work** | Same operation in two places (handler + process thread) | Pick one path |
| **Redundant events** | Wiring a handler that does nothing | Remove the wiring |

---

## 9. Performance Review

Performance review is not premature optimization. It's about ensuring the code doesn't have obvious inefficiencies that will become painful later.

### 9.1 Allocation Analysis

Allocations in hot paths are the #1 performance problem in managed languages.

**What to look for:**
- [ ] No per-message allocations in the receive loop
- [ ] No string concatenation in hot paths (use `StringBuilder` or structured logging)
- [ ] No boxing of value types in tight loops
- [ ] No temporary arrays or collections in the critical path
- [ ] Pool-based allocation for frequently created objects

**How to verify:** The reviewer can't always profile, but can flag obvious patterns:
- `new` inside a loop or callback → flag
- `string` formatting in high-frequency paths → flag
- LINQ with `.ToArray()` or `.ToList()` in hot paths → flag

### 9.2 Data Structure Appropriateness

| Scenario | Bad Choice | Good Choice |
|---|---|---|
| Frequent lookup by key | `List<T>` (O(n) search) | `Dictionary<K,V>` or `ConcurrentDictionary` |
| Frequent insertion/removal by index | `List<T>` (O(n) shift) | `LinkedList<T>` or sorted structure |
| Many readers, few writers | `List<T>` with lock | `ReadOnlyCollection` + swap on write |
| Concurrent access | `List<T>` | `ConcurrentDictionary` or partitioned locks |
| Small fixed set of values | `Dictionary` | Enum with array indexing |

### 9.3 Unnecessary Copying

- **Span/Memory for slices** — avoid `.ToArray()` copies when a slice suffices
- **Pass by reference** — use `ref` or `in` for large structs passed frequently
- **Struct vs class** — structs copy on every pass; classes share a reference
- **String interning** — don't rely on interning for equality, use `StringComparer`

### 9.4 Cache Locality & Memory Layout

- Sequential access patterns are faster than random — prefer arrays over linked structures
- Small, frequently accessed objects should be packed — avoid padding and large gaps
- Large objects with rare access should not share cache lines with hot data

### 9.5 Async State Machine Overhead

- `async` methods generate a state machine struct — allocation on first yield
- `ValueTask` vs `Task` — `ValueTask` avoids allocation when the result is already available
- `.Result` / `.Wait()` — blocks a thread, potential deadlock in sync-over-async
- Synchronous completion path — check if the operation can complete synchronously to avoid the state machine entirely

---

## 10. Security Review

Security is not a separate concern bolted on — it's part of every dimension. This section covers security-specific checks.

### 10.1 Input Validation

- [ ] All external input is validated at the boundary — not trusted downstream
- [ ] Length limits are enforced on all inputs
- [ ] Type/encoding is validated — no implicit conversion from untrusted data
- [ ] Numeric overflow is prevented — use checked contexts or saturating arithmetic
- [ ] Deserialization targets known types — no polymorphic deserialization of untrusted data

### 10.2 Credential & Secret Handling

- [ ] Secrets are not logged, printed, or serialized
- [ ] Keys are not hardcoded or checked into source control
- [ ] Credentials are stored in secure storage, not configuration files
- [ ] Credentials are rotated periodically and support rotation

### 10.3 Cryptography

- [ ] No homebrew cryptography — use platform-provided or audited libraries
- [ ] Cipher modes are appropriate (authenticated encryption for network data)
- [ ] Key derivation uses a proper KDF (Argon2, PBKDF2) — not raw hash
- [ ] Randomness uses a CSPRNG (`RandomNumberGenerator`) — not `Random`
- [ ] Certificate validation is not disabled in production

### 10.4 Buffer Safety

- [ ] All buffer accesses are bounds-checked
- [ ] Length prefixes are validated against buffer capacity
- [ ] No integer overflow in size calculations
- [ ] Oversized inputs are rejected, not truncated
- [ ] Format string injection is prevented

### 10.5 Principle of Least Privilege

- [ ] Network exposure is minimized — only necessary ports open
- [ ] File access uses least-privileged permissions
- [ ] Internal APIs are not exposed externally
- [ ] Admin/management interfaces are separate from data paths

---

## 11. Communication & Feedback

A review is only as good as the feedback it produces. Poorly communicated findings are ignored.

### 11.1 Writing Actionable Feedback

Each finding should be:

1. **Specific** — point to the exact line and code
2. **Concrete** — describe what goes wrong, not "this seems wrong"
3. **Contextual** — explain why it matters in this context
4. **Constructive** — suggest a fix or direction, don't just criticize
5. **Prioritized** — mark severity so the author knows what to address first

**Good:**
> Line 42: `_state` is read by the polling thread and written by the callback thread without synchronization. Under concurrent access, the read can return a stale value, causing the polling loop to skip or double-arm. Consider `volatile` or `Volatile.Read`.

**Bad:**
> This is racy. Fix it.

### 11.2 Tone & Specificity

- **Address the code, not the author** — "this method" not "you forgot"
- **Assume good intent** — the author likely didn't intend to introduce a bug
- **Ask questions for uncertainty** — "is this intentional?" not "this is wrong"
- **Praise good design** — positive feedback is as important as negative
- **One finding per comment** — don't bundle multiple issues in one comment

### 11.3 Priority Ordering

Structure feedback by severity to guide the author:

1. **Critical/High** — must fix before merge
2. **Medium** — should fix, can discuss alternatives
3. **Low/Info** — nice to have, discuss next time

### 11.4 What NOT to Comment On

- Formatting and style (leave to formatters/linters)
- Trivial naming nitpicks that don't affect understanding
- Personal preference without a principle behind it
- Things the author explicitly asked to defer

### 11.5 Questions vs Requirements

- **Questions** — "why did you choose X over Y?" "is this intentional?" — invite discussion
- **Requirements** — "this must be synchronized" "this will leak" — state clearly
- Mark questions as such so the author isn't forced to fix them

---

## 12. Review Process & Psychology

Good reviews require awareness of the reviewer's own limitations and biases.

### 12.1 Cognitive Biases

| Bias | Effect | Mitigation |
|---|---|---|
| **Confirmation bias** | Looking for evidence that confirms first impression | Read for understanding first, critique second |
| **Recency bias** | Over-weighting recent changes, under-weighting old code | Review the full context, not just diffs |
| **Fatigue** | Missing issues after prolonged review | Limit review sessions to 400-600 lines |
| **Authority bias** | Agreeing with senior reviewer's findings without verification | Independently verify each finding |
| **Hindsight bias** | "obviously this was wrong" — the author didn't have that insight | Evaluate the author's decision in context |
| **Dunning-Kruger** | Overconfident in unfamiliar domains | Defer to domain experts, ask questions |

### 12.2 Review Size vs Quality

| Size | Review Quality | Recommendation |
|---|---|---|
| < 100 lines | High — thorough | Ideal |
| 100–400 lines | Good — focused | Normal |
| 400–1000 lines | Moderate — fatigue sets in | Split if possible |
| > 1000 lines | Low — most issues missed | Split into multiple reviews |

**Rule:** If a change is too large to review in one sitting, ask the author to split it.

### 12.3 When to Escalate vs Defer

- **Escalate:** Security vulnerabilities, data corruption risks, architectural violations
- **Defer:** Style preferences, "nice to have" improvements, speculative optimizations
- **Discuss:** Design trade-offs, alternative approaches, API changes

### 12.4 Common Reviewer Failures

1. **Style over substance** — spending time on naming and formatting, missing the logic bug
2. **Happy-path review** — only reviewing the success path, missing error handling
3. **Diff-only review** — not reading surrounding context for subtle issues
4. **Rubber-stamping** — approving without reading, especially on large changes
5. **Nit-bombing** — leaving dozens of trivial comments, burying the real issues
6. **Over-engineering** — suggesting solutions that are more complex than the problem
7. **Missing the forest** — finding bugs but missing the architectural flaw
8. **Review by assertion** — stating something is wrong without explaining why

### 12.5 Verification Discipline

A finding is not real until verified:

1. **Trace the code path** — confirm the issue exists in the actual code, not the summary
2. **Read the spec/contract** — what the code *claims* to do vs what it *does*
3. **Consider the caller** — is the issue actually triggered by real usage patterns?
4. **Check for existing guards** — is there a defense you missed?
5. **Reproduce mentally** — walk through the execution step by step

---

## 13. Finding Classification

### 13.1 Severity Levels

| Severity | Criteria | Example | Response |
|---|---|---|---|
| **Critical** | Data corruption, security vulnerability, always-triggering resource leak | Segment not released on error path | Must fix before merge |
| **High** | Race condition, crash under load, logic error that can occur | Unsynchronized shared state access | Must fix before merge |
| **Medium** | Suboptimal performance, confusing API, missing error handling, potential edge case | No guard against double-dispose | Should fix, can discuss |
| **Low** | Minor inefficiency, naming inconsistency, documentation gap | Method name doesn't match convention | Nice to fix |
| **Info** | Style suggestion, potential improvement, educational note | Consider using `TryX` pattern | No action required |

### 13.2 Categories

| Category | What It Covers |
|---|---|
| **Correctness** | Logic errors, wrong behavior, incorrect invariants |
| **Thread Safety** | Race conditions, deadlock, synchronization gaps |
| **Resource Management** | Memory leaks, dispose issues, pool leaks |
| **API Design** | Naming, consistency, usability, surface area |
| **Architecture** | Layer boundaries, coupling, responsibility, spec alignment |
| **Error Handling** | Missing error paths, swallowed exceptions, incomplete coverage |
| **Performance** | Inefficiency, unnecessary allocations, suboptimal structures |
| **Security** | Vulnerabilities, credential handling, crypto misuse |
| **Documentation** | Missing docs, stale comments, unclear intent |
| **Testing** | Missing tests, incomplete coverage, testing implementation over behavior |
| **Spec Compliance** | Deviation from specification, undocumented changes |

### 13.3 Finding Format Template

```
**[Severity] — [Category]: [Short Title]**
- **File**: `path/to/file.cs:line`
- **Problem**: What's wrong, in one or two sentences
- **Impact**: What could go wrong, and under what conditions
- **Evidence**: Code trace or explanation showing why the issue exists
- **Fix**: How to address it, with specific suggestion
```

---

## 14. Language-Specific: C# / .NET

### 14.1 Memory Management

- [ ] `IDisposable` pattern correctly implemented (virtual `Dispose(bool)`, `SuppressFinalize`)
- [ ] No finalizers unless unmanaged resources are directly held
- [ ] `struct` vs `class` used appropriately (value semantics vs reference semantics)
- [ ] `Memory<T>` and `Span<T>` used to avoid allocations for slicing
- [ ] No pinned references leaked — `GCHandle` properly freed
- [ ] Event handlers don't cause GC leaks (weak events or unsubscribe pattern)

### 14.2 Nullable Reference Types

- [ ] Nullable enabled consistently across all projects in the solution
- [ ] No unnecessary `!` suppression — each suppression has a documented reason
- [ ] Return values marked nullable when the method can return null
- [ ] Null checks present where nullable types are used
- [ ] `NullConditional` (`?.`) used for safe navigation

### 14.3 Async/Await

- [ ] Async methods return `Task` or `Task<T>` — not `void` (except event handlers)
- [ ] No `.Result` or `.Wait()` — deadlock risk in sync-over-async
- [ ] `CancellationToken` passed through async chains — not swallowed
- [ ] `ValueTask` used when synchronous completion is common — not for every method
- [ ] `ConfigureAwait(false)` in library code where synchronization context is irrelevant
- [ ] Async streams / iterators used correctly with disposal

### 14.4 Collections

- [ ] `ConcurrentDictionary` used for shared collections with concurrent access
- [ ] Collection initializers for small static collections
- [ ] Capacity hints (`new List<T>(capacity)`) for known-size collections
- [ ] `IReadOnlyList`/`IEnumerable` returned where mutation is not needed
- [ ] `ArrayPool<T>` used for temporary buffers in hot paths
- [ ] No `foreach` over collections that may be modified by another thread

### 14.5 Generics

- [ ] Generic constraints appropriate (`where T : class`, `where T : new()`, `where T : notnull`)
- [ ] Generic variance used where applicable (`in`/`out` on interfaces)
- [ ] Default interface methods used judiciously — not as a replacement for abstract classes
- [ ] Generic math / constraints (`where T : unmanaged`, `INumber<T>`) used for numeric operations

### 14.6 Project Structure

- [ ] Consistent target framework across related projects
- [ ] No unnecessary dependencies — each dependency has a stated purpose
- [ ] Analyzer settings consistent (nullable, implicit usings, langversion)
- [ ] XML doc comments on public API, not on private helpers unless complex
- [ ] Internal visibility preferred over public — expose only what's needed

### 14.7 Common C# Pitfalls

| Pitfall | Description | Fix |
|---|---|---|
| **Captured loop variable** | Lambda captures the loop variable, not its value | Copy to a local variable in the loop |
| **Boxing in generics** | Generic constraint causes implicit boxing | Use `where T : unmanaged` or interfaces |
| **`string` concatenation in loops** | Each concat allocates a new string | Use `StringBuilder` or `StringWriter` |
| **`IEnumerable` re-enumeration** | `foreach` re-executes the query | Materialize with `.ToList()` if repeated |
| **`Dictionary` thread safety** | `Dictionary` is NOT thread-safe even for reads | Use `ConcurrentDictionary` or lock |
| **`Interlocked` on references** | `Interlocked.CompareExchange` works on references | Ensure reference equality is what you want |
| **Exception filtering** | `catch when` can have side effects in the condition | Keep conditions side-effect-free |

---

## 15. Domain-Specific: Networking / I/O

### 15.1 Socket Lifecycle

- [ ] Socket lifecycle is properly managed (bind → listen → accept → close)
- [ ] Graceful shutdown with `Shutdown()` before `Close()`
- [ ] `SO_LINGER` configured appropriately for the use case
- [ ] Keepalive configured for long-lived connections
- [ ] No socket leaks on error or abnormal disconnect
- [ ] `SocketError` mapped to meaningful, actionable error codes

### 15.2 Framing Protocol

- [ ] Length prefix is correct size and byte order
- [ ] Fragmented reads handled (partial header, partial payload, multiple frames in one read)
- [ ] Oversized frames rejected with explicit error — not silently truncated
- [ ] Zero-length frames handled (graceful ignore or protocol error)
- [ ] Frame boundary correctness — no inter-frame bleed on variable-length payloads

### 15.3 Buffer Management

- [ ] Segment/pool size is appropriate for the maximum message size
- [ ] Rent/release balance is maintained on all code paths
- [ ] Pool exhaustion is handled — graceful rejection, not crash
- [ ] No double-release or use-after-release
- [ ] Buffer slicing preserves ownership — the original owner releases

### 15.4 I/O Error Handling

- [ ] `WSAEWOULDBLOCK` / non-blocking equivalent is distinguished from real errors
- [ ] Connection reset / abort is handled explicitly
- [ ] Graceful FIN is distinguished from abnormal disconnect
- [ ] Timeout errors are actionable — the operation can be retried or cancelled
- [ ] Socket errors in callbacks don't crash the I/O loop

### 15.5 Callback / Event Design

- [ ] Events fire on appropriate threads — documented, not assumed
- [ ] Event handler exceptions are caught and contained by the publisher
- [ ] Event arguments carry sufficient context for the handler to act
- [ ] No memory leak from event subscriptions — unsubscribe on dispose
- [ ] Events don't synchronously block the I/O thread

### 15.6 Threading Model

- [ ] SAEA / async I/O callbacks handled correctly on thread-pool threads
- [ ] No blocking calls on thread-pool threads — no thread starvation
- [ ] Application owns the threading model — the library doesn't impose one
- [ ] Single-flight semantics enforced — only one in-flight send/receive per connection
- [ ] Callback re-entrancy is prevented or documented

### 15.7 Serialization Pipeline

- [ ] Serialize path: calculate size → allocate buffer → write → send
- [ ] Deserialize path: read frame → validate size → dispatch → release
- [ ] Size calculation is exact — no guessing, no truncation
- [ ] Type dispatch uses a validated registry — unknown types are rejected
- [ ] Encryption/decryption is a separate, composable step — not baked into serialization
- [ ] Segment lifecycle is clear: who rents, who releases, when ownership transfers

---

## 16. References

- [Google Engineering Practices — Code Reviews](https://google.github.io/eng-practices/review/)
- [Google Open Source — Healthy Code Reviews](https://developers.google.com/opensource/references/healthy-code-reviews)
- [Atlassian — Code Reviews](https://www.atlassian.com/agile/software-development/code-reviews)
- [Max Schneider — What is a Good Code Review?](https://maxschneider.com/what-is-a-good-code-review/)
- [GitKraken — Ultimate Guide to Code Reviews](https://www.gitkraken.com/blog/ultimate-guide-to-code-reviews/)
- [Stripe — Engineering Blog on Code Review](https://stripe.com/blog/)
- [Microsoft — .NET Design Guidelines](https://learn.microsoft.com/en-us/dotnet/standard/design-guidelines/)
- [Linear — Engineering Blog on Code Quality](https://linear.dev/blog/)
