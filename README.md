# Concurrent Transaction Lock Manager

## Overview

A standalone, in-memory C++17 concurrency-control component implementing rigorous
two-phase locking and queue-aware deadlock detection. It coordinates transactions
over a fixed set of string keys and integer values, allowing concurrent readers
while isolating conflicting accesses and resolving deadlocks. It is a component
for studying transaction concurrency control, not a complete database engine.

## Key features

- Shared and exclusive logical locks with transaction-scoped ownership.
- Fair per-resource waiting queues and compatible reader admission.
- Condition-variable-based blocking.
- Queue-aware wait-for graph construction.
- Recursive DFS-based cycle detection and cycle reconstruction.
- Requester-based victim selection and automatic deadlock rollback.
- Private staged writes and atomic in-memory commit.
- Rigorous two-phase locking: all logical locks remain held until commit or abort.

## Architecture

```text
Transaction handle
  ID, originating manager, lifecycle state
  owned resource keys, optional pending key, private staged writes
          |
          v
LockManager
  committed data: key -> integer
  resource table: key -> holder map + ordered waiting queue
  internal metadata mutex + condition variable
          |
          v  derived when a new request blocks
Wait-for graph: waiting transaction -> blocking transactions
```

The holder map records transaction IDs and lock modes. Each resource's queue is a
vector of pending requests in arrival order. A transaction tracks its owned keys
so completion can release its locks without scanning the entire resource table.
Its staged-write map is private until commit; reads first consult that map.

The **internal mutex** protects metadata and data accesses during API operations.
The **logical locks** belong to transactions and survive individual API calls.
A blocked acquisition releases the internal mutex through `condition_variable::wait`
while retaining its existing logical locks. Other transactions can therefore make
progress on unrelated resources. After waking, the acquisition rechecks eligibility
under the mutex.

## Core algorithms

1. **Unified blocker computation.** For a resource request, collect incompatible
   holders other than the requester and incompatible requests earlier in its
   waiting queue. A fresh request examines the whole queue. The same rule drives
   both admission and graph construction.
2. **Fair admission.** Grant a request only when its blocker set is empty.
   Compatible readers may hold a resource together, including after a queued
   writer completes. A late reader cannot bypass an earlier writer. Sufficient
   existing ownership is reused immediately; shared-to-exclusive upgrades are
   rejected without discarding the existing lock or aborting the transaction.
3. **Wait-for graph.** On each newly blocked acquisition, enqueue the request and
   rebuild outgoing edges from every waiter to its blockers. Blocker-only vertices
   have no outgoing edges. An eligible waiter may have an empty adjacency set.
4. **DFS and cycle reconstruction.** Recursive DFS marks vertices white, gray or
   black. An edge to a gray vertex identifies a cycle on the current traversal
   path. The returned cycle repeats its first ID at the end; its starting vertex
   and traversal order are unspecified.
5. **Requester-based victim selection.** Abort the requester that introduced the
   cycle, remove its pending request and owned locks, discard its writes and wake
   waiters. `DeadlockError` preserves the actual victim ID, directed cycle and
   graph from before cleanup.
6. **Commit and abort.** Commit publishes every staged value under the mutex
   before releasing any logical lock. Abort clears the staged writes without
   publishing them. Both remove pending requests and ownership, set a terminal
   state and notify waiters. Terminal transactions reject further operations.

### Why queue dependencies matter

Consider these requests in this order (T1, T2 and T3 label transactions):

```text
T1 holds SHARED(X).
T3 holds EXCLUSIVE(Y).
T2 requests EXCLUSIVE(X) and waits behind T1.
T3 requests SHARED(X) and waits behind T2.
T1 requests EXCLUSIVE(Y).

T1 -> T3 -> T2 -> T1
```

The edge `T3 -> T2` comes from the waiting queue. T3's shared request is compatible
with T1's shared ownership, so there is no `T3 -> T1` edge. A holder-only graph
would miss `T3 -> T2` and therefore miss this deadlock. T1 closes the cycle and is
aborted, allowing T2 and then T3 to proceed.

Requester abort is sufficient because the live graph is acyclic before each new
blocking request. Under the single-caller, single-pending-request contract and
serialized metadata updates, appending a request adds outgoing edges only from
that requester. Older waiters do not depend on later queue entries. Granting a
queued lock does not introduce a new dependency: incompatible later waiters
already depended on that request. Releases only remove dependencies. Thus every
new cycle contains the newly blocked requester, and removing it eliminates all
cycles introduced by that acquisition, even if DFS reports only one.

## Public API and usage

`LockManager(std::unordered_map<std::string, int> initial_data)` fixes the key set.
The public methods are:

```cpp
Transaction begin();
void acquire(Transaction&, const std::string& key, LockMode);
int read(Transaction&, const std::string& key);
void write(Transaction&, const std::string& key, int value);
void commit(Transaction&);
void abort(Transaction&);
```

`read` requests `LockMode::SHARED`; `write` requests `LockMode::EXCLUSIVE`.
Acquire exclusive ownership **before reading** for read-modify-write:

```cpp
#include "lock_manager.h"
#include <iostream>

int main() {
    LockManager manager({{"counter", 0}});
    auto transaction = manager.begin();
    manager.acquire(transaction, "counter", LockMode::EXCLUSIVE);
    const int value = manager.read(transaction, "counter");
    manager.write(transaction, "counter", value + 1);
    manager.commit(transaction);

    auto reader = manager.begin();
    std::cout << manager.read(reader, "counter") << '\n'; // 1
    manager.commit(reader);
}
```

Handles expose `id()` and cannot be copied or moved. C++17 guaranteed copy elision
allows initialization from `begin()`. Unknown keys throw `std::out_of_range`;
foreign handles and invalid lock modes throw `std::invalid_argument`. Upgrades
and operations on completed transactions throw `std::logic_error`.
`DeadlockError::victim_id()`, `cycle()` and `graph()` expose the detection snapshot.
The requester is already aborted when this error reaches its caller; do not
attempt to commit or abort it again. Ordinary active transactions must be
explicitly completed by their owner, including on application error paths.

## Build and run

Use a C++17 compiler and the standard library; no external dependencies or build
system are required. From the repository directory:

```bash
c++ -std=c++17 -Wall -Wextra -Wpedantic -pthread \
    lock_manager.cpp demo.cpp -o demo

./demo
```

```bash
c++ -std=c++17 -Wall -Wextra -Wpedantic -pthread \
    lock_manager.cpp test_lock_manager.cpp -o test_lock_manager

./test_lock_manager
```

The demo shows simultaneous readers, fair admission and deadlock rollback with
the pre-cleanup graph. The eight tests cover compatibility, admission fairness,
reuse and rejection, commit and explicit abort, conventional deadlock rollback,
queue-dependent deadlock, independent resource progress and 400 concurrent
transactional increments.

Test and demo inspection helpers copy observations under the manager mutex using
narrow friend access; they add no public API or production instrumentation.
Atomic gates keep transactions at observable states. Five-second observation,
worker and overall execution deadlines fail the executable instead of leaving
workers hanging. Successful runs join every worker. There are no scheduling
sleeps. The tests do not instrument or assert re-entry into a condition wait.

Where supported, compile the tests with ThreadSanitizer:

```bash
c++ -std=c++17 -Wall -Wextra -Wpedantic -pthread -g -O1 -fsanitize=thread \
    lock_manager.cpp test_lock_manager.cpp -o test_lock_manager_tsan

./test_lock_manager_tsan
```

Repeated tests and sanitizer runs provide evidence for the exercised executions;
they do not establish correctness for every possible execution.

## Complexity analysis

Let `R` be the number of fixed resources; `H_r` and `Q_r` the holder and waiter
counts on resource `r`; `V` and `E` the graph's vertex and distinct edge counts;
`K` the completing transaction's owned-key count; `W` its staged-write count; and
`Q_p` its pending resource's queue length (zero if there is no pending request).

| Operation | Expected time |
|---|---|
| Blocker computation on resource `r` | `O(H_r + Q_r)`; a queued request scans only its earlier queue prefix |
| Wait-for graph construction | `O(R + sum_r(Q_r * H_r + Q_r^2))` |
| DFS cycle detection and reconstruction | `O(V + E)` for the already-built graph |
| Commit | `O(W + K)` under the single-caller contract (no concurrent pending acquisition) |
| Abort, including deadlock cleanup | `O(W + K + Q_p)` |

These bounds assume expected constant-time hash-table operations, treating key
hashing/comparison costs as constant. Adversarial hash collisions can make hash
operations linear in table size. Queue erasure includes vector element shifts.
Notification, scheduler delays and time blocked acquiring locks are excluded.

The graph uses `O(V + E)` space; DFS requires `O(V)` auxiliary space, including its
recursive stack. Dense graphs can have `O(V^2)` edges. The complete detection
operation costs graph construction **plus** DFS, not simply `O(V + E)`: blocker
computation repeatedly scans queues and holders, including compatible entries
that do not produce edges.

## Correctness guarantees

With a fixed key set, integer values accessed only through this manager, one
calling thread per transaction, explicit completion and a live originating
manager, rigorous two-phase locking provides conflict-serializable committed
transactions. Shared locks prevent writers from changing previously read keys,
providing repeatable point reads. Exclusive locks and private staged writes
prevent dirty reads and dirty writes.

Acquiring exclusive ownership before a read-modify-write prevents lost updates.
Commit publishes the entire write set while holding the internal mutex and before
releasing logical locks, so other API calls cannot observe a partially published
commit. These are in-memory guarantees for normally executing operations, not
crash-recovery or allocation-failure guarantees.

## Design trade-offs and limitations

- A single internal metadata mutex serializes metadata work and data publication.
- `notify_all()` can wake transactions whose requests are still ineligible.
- Every newly blocked acquisition rebuilds the graph. Heavy contention can
  produce quadratic queue dependencies and repeated scanning.
- Recursive DFS has stack depth proportional to the traversal depth; this
  implementation targets small workloads.
- No lock upgrades. Plan writes by acquiring exclusive ownership before reading.
- No persistence, write-ahead log or crash durability.
- No range or predicate locking; the key set is fixed at construction.
- No distributed transactions, automatic retries or background detector.
- Queue fairness prevents incompatible late arrivals from bypassing earlier
  requests, but gives no unconditional starvation-freedom guarantee. Progress
  still depends on scheduling and owners completing; repeated victim selection
  can also prevent a retried application operation from completing.
- One calling thread per transaction, with at most one outstanding blocking
  acquisition. Do not share a handle between concurrent callers.
- Transactions require explicit commit or abort; handle destruction does not
  release locks. The originating manager must outlive its handles and every
  thread using it. There is no timeout or cancellation API for lock acquisition;
  the test/demo deadlines belong only to those executables.

The project does not claim production-grade performance, durability or scalability.
