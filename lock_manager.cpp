#include "lock_manager.h"

#include <algorithm>
#include <limits>
#include <stdexcept>
#include <utility>

DeadlockError::DeadlockError(TransactionId victim_id, std::vector<TransactionId> cycle,
                           WaitForGraph graph)
    : std::runtime_error("Deadlock detected; requesting transaction aborted"),
      victim_id_(victim_id), cycle_(std::move(cycle)), graph_(std::move(graph)) {}

LockManager::LockManager(std::unordered_map<std::string, int> initial_data)
    : data_(std::move(initial_data)) {
    for (const auto& item : data_)
        lock_table_.emplace(item.first, Resource{});
}

Transaction LockManager::begin() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (next_id_ == std::numeric_limits<TransactionId>::max())
        throw std::overflow_error("Transaction IDs exhausted");
    return Transaction(next_id_++, this);
}

bool LockManager::compatible(LockMode first, LockMode second) {
    return first == LockMode::SHARED && second == LockMode::SHARED;
}

void LockManager::validate_transaction_locked(const Transaction& transaction) const {
    if (transaction.manager_ != this)
        throw std::invalid_argument("Transaction belongs to another manager");
    if (transaction.state_ != TransactionState::ACTIVE)
        throw std::logic_error("Transaction is no longer active");
}

std::unordered_set<TransactionId> LockManager::blockers_locked(
    const Resource& resource, TransactionId transaction_id, LockMode mode) const {
    std::unordered_set<TransactionId> blockers;
    for (const auto& holder : resource.holders) {
        if (holder.first != transaction_id && !compatible(holder.second, mode))
            blockers.insert(holder.first);
    }
    // A fresh request follows the whole queue; a queued request stops at itself.
    for (const auto& request : resource.waiting_queue) {
        if (request.transaction_id == transaction_id)
            break;
        if (!compatible(request.mode, mode))
            blockers.insert(request.transaction_id);
    }
    return blockers;
}

WaitForGraph LockManager::build_wait_for_graph_locked() const {
    WaitForGraph graph;
    for (const auto& item : lock_table_) {
        const Resource& resource = item.second;
        for (const auto& request : resource.waiting_queue)
            graph[request.transaction_id] =
                blockers_locked(resource, request.transaction_id, request.mode);
    }
    // Blocker-only vertices have no outgoing edges; eligible waiters keep empty entries.
    return graph;
}

// Recursive DFS uses stack space proportional to traversal depth: small workloads only.
bool LockManager::visit_cycle(TransactionId vertex, const WaitForGraph& graph,
                              std::unordered_map<TransactionId, VisitState>& states,
                              std::vector<TransactionId>& path, std::vector<TransactionId>& cycle) {
    states[vertex] = VisitState::GRAY;
    path.push_back(vertex);
    const auto outgoing = graph.find(vertex);
    if (outgoing != graph.end()) {
        for (TransactionId neighbour : outgoing->second) {
            if (states[neighbour] == VisitState::WHITE) {
                if (visit_cycle(neighbour, graph, states, path, cycle))
                    return true;
            } else if (states[neighbour] == VisitState::GRAY) {
                const auto start = std::find(path.begin(), path.end(), neighbour);
                cycle.assign(start, path.end());
                cycle.push_back(neighbour);
                return true;
            }
        }
    }
    path.pop_back();
    states[vertex] = VisitState::BLACK;
    return false;
}

std::vector<TransactionId> LockManager::find_cycle(const WaitForGraph& graph) {
    std::unordered_map<TransactionId, VisitState> states;
    std::vector<TransactionId> path;
    std::vector<TransactionId> cycle;
    for (const auto& vertex : graph) {
        if (states[vertex.first] == VisitState::WHITE &&
            visit_cycle(vertex.first, graph, states, path, cycle))
            break;
    }
    return cycle;
}

bool LockManager::grant_locked(Transaction& transaction, const std::string& key, LockMode mode) {
    validate_transaction_locked(transaction);
    if (mode != LockMode::SHARED && mode != LockMode::EXCLUSIVE)
        throw std::invalid_argument("Invalid lock mode");
    Resource& resource = lock_table_.at(key);
    const auto existing = resource.holders.find(transaction.id_);
    if (existing != resource.holders.end()) {
        if (existing->second == LockMode::SHARED && mode == LockMode::EXCLUSIVE)
            throw std::logic_error("Shared-to-exclusive upgrades are unsupported");
        return true;
    }
    if (!blockers_locked(resource, transaction.id_, mode).empty())
        return false;
    if (transaction.pending_key_) {
        for (auto request = resource.waiting_queue.begin();
             request != resource.waiting_queue.end(); ++request) {
            if (request->transaction_id == transaction.id_) {
                resource.waiting_queue.erase(request);
                break;
            }
        }
        transaction.pending_key_.reset();
    }
    resource.holders.emplace(transaction.id_, mode);
    transaction.held_keys_.insert(key);
    condition_.notify_all();
    return true;
}

void LockManager::acquire(Transaction& transaction, const std::string& key, LockMode mode) {
    std::unique_lock<std::mutex> lock(mutex_);
    acquire_locked(transaction, key, mode, lock);
}

int LockManager::read(Transaction& transaction, const std::string& key) {
    std::unique_lock<std::mutex> lock(mutex_);
    acquire_locked(transaction, key, LockMode::SHARED, lock);
    const auto staged = transaction.staged_writes_.find(key);
    if (staged != transaction.staged_writes_.end())
        return staged->second;
    return data_.at(key);
}

void LockManager::write(Transaction& transaction, const std::string& key, int value) {
    std::unique_lock<std::mutex> lock(mutex_);
    acquire_locked(transaction, key, LockMode::EXCLUSIVE, lock);
    transaction.staged_writes_[key] = value;
}

void LockManager::acquire_locked(Transaction& transaction, const std::string& key, LockMode mode,
                                std::unique_lock<std::mutex>& lock) {
    if (grant_locked(transaction, key, mode))
        return;
    Resource& resource = lock_table_.at(key);
    try {
        resource.waiting_queue.push_back({transaction.id_, mode});
        transaction.pending_key_ = key;
        auto graph = build_wait_for_graph_locked();
        auto cycle = find_cycle(graph);
        if (!cycle.empty()) {
            // Tail insertion adds outgoing edges only from this previously nonwaiting requester.
            // Every new cycle contains it; aborting it restores the acyclic live graph.
            if (std::find(cycle.begin(), cycle.end(), transaction.id_) == cycle.end())
                throw std::logic_error("Internal defect: deadlock cycle excludes requester");
            DeadlockError error(transaction.id_, std::move(cycle), std::move(graph));
            finish_locked(transaction, TransactionState::ABORTED);
            throw error;
        }
        condition_.notify_all();
        while (true) {
            // Revalidate state and eligibility under the mutex after every wakeup.
            if (grant_locked(transaction, key, mode))
                return;
            condition_.wait(lock);
        }
    } catch (...) {
        if (lock.owns_lock() && transaction.state_ == TransactionState::ACTIVE)
            finish_locked(transaction, TransactionState::ABORTED);
        throw;
    }
}

void LockManager::finish_locked(Transaction& transaction, TransactionState terminal_state) {
    validate_transaction_locked(transaction);
    // Publish the entire write set under mutex_ before releasing any logical lock.
    // Fixed keys and integer values let commit update existing entries in place.
    if (terminal_state == TransactionState::COMMITTED) {
        for (const auto& staged : transaction.staged_writes_)
            data_.at(staged.first) = staged.second;
    }
    transaction.staged_writes_.clear();
    if (transaction.pending_key_) {
        auto& queue = lock_table_.at(*transaction.pending_key_).waiting_queue;
        for (auto request = queue.begin(); request != queue.end(); ++request) {
            if (request->transaction_id == transaction.id_) {
                queue.erase(request);
                break;
            }
        }
        transaction.pending_key_.reset();
    }
    for (const auto& key : transaction.held_keys_)
        lock_table_.at(key).holders.erase(transaction.id_);
    transaction.held_keys_.clear();
    transaction.state_ = terminal_state;
    condition_.notify_all();
}

void LockManager::commit(Transaction& transaction) {
    std::lock_guard<std::mutex> lock(mutex_);
    finish_locked(transaction, TransactionState::COMMITTED);
}

void LockManager::abort(Transaction& transaction) {
    std::lock_guard<std::mutex> lock(mutex_);
    finish_locked(transaction, TransactionState::ABORTED);
}
