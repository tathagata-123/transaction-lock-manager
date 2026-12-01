#include "lock_manager.h"

#include <limits>
#include <stdexcept>
#include <utility>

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

void LockManager::acquire_locked(Transaction& transaction, const std::string& key, LockMode mode,
                                std::unique_lock<std::mutex>& lock) {
    if (grant_locked(transaction, key, mode))
        return;
    Resource& resource = lock_table_.at(key);
    try {
        resource.waiting_queue.push_back({transaction.id_, mode});
        transaction.pending_key_ = key;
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
    transaction.staged_writes_.clear();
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
