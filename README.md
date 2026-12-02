# Concurrent Transaction Lock Manager

A C++17 implementation of rigorous two-phase locking over a fixed set of string
keys and integer values. It supports concurrent readers, fair admission of
conflicting requests and deadlock detection that accounts for waiting queues.

- Shared and exclusive locks remain held until commit or abort.
- Blocked requests wait on a condition variable.
- Recursive DFS detects cycles; the transaction that creates a deadlock is aborted.
- Writes are staged privately and published atomically in memory on commit.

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

Each resource has a holder map of transaction IDs to lock modes and a vector of
pending requests in arrival order. Transactions track owned keys for cleanup and
staged writes for read-your-writes behaviour.

The internal mutex protects metadata and data during API operations. Logical locks
belong to transactions and survive API calls. A blocked acquisition releases the
mutex through `condition_variable::wait` while retaining its logical locks, so
other transactions can progress on unrelated resources. After waking, it rechecks
eligibility under the mutex.

## Core algorithms

1. **Unified blocker computation.** For a resource request, collect incompatible
   holders other than the requester and incompatible requests earlier in its
   waiting queue. A fresh request examines the whole queue. The same rule drives
   both admission and graph construction.
2. **Fair admission.** Grant a request only when its blocker set is empty.
   Compatible readers may hold a resource together. A late reader cannot bypass
   an earlier writer. Sufficient existing ownership is reused immediately;
   shared-to-exclusive upgrades are rejected without discarding the existing
   lock or aborting the transaction.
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

Consider three transactions making these requests in order:

```text
T1 holds SHARED(X).
T3 holds EXCLUSIVE(Y).
T2 requests EXCLUSIVE(X) and waits behind T1.
T3 requests SHARED(X) and waits behind T2.
T1 requests EXCLUSIVE(Y).

T1 -> T3 -> T2 -> T1
```

The queue creates `T3 -> T2`. T3's shared request is compatible with T1's shared
ownership, so there is no `T3 -> T1` edge. A holder-only graph would miss this
deadlock. T1 closes the cycle and is aborted, allowing T2 and then T3 to proceed.

The live graph is acyclic before each new blocking request. With one caller and
at most one pending request per transaction, appending a request adds outgoing
edges only from that requester: older waiters do not depend on later entries.
Granting a queued lock adds no new dependency because incompatible later waiters
already depended on it; releases only remove dependencies. Every new cycle
therefore contains the requester, and aborting it removes all cycles introduced
by the acquisition, even if DFS reports only one.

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

Use a C++17 compiler and the standard library. From the repository directory:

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

Where supported, compile the tests with ThreadSanitizer:

```bash
c++ -std=c++17 -Wall -Wextra -Wpedantic -pthread -g -O1 -fsanitize=thread \
    lock_manager.cpp test_lock_manager.cpp -o test_lock_manager_tsan

./test_lock_manager_tsan
```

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
recursive stack. Dense graphs can have `O(V^2)` edges. Total detection time
includes both graph construction and DFS: blocker computation also scans
compatible entries that produce no edges.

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
- No lock upgrades; read-modify-write requires exclusive ownership before reading.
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
  thread using it. There is no timeout or cancellation API for lock acquisition.
