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
    for (const auto& holder : resource.holders) {
        if (!compatible(holder.second, mode))
            return false;
    }
    resource.holders.emplace(transaction.id_, mode);
    transaction.held_keys_.insert(key);
    return true;
}

void LockManager::finish_locked(Transaction& transaction, TransactionState terminal_state) {
    validate_transaction_locked(transaction);
    for (const auto& key : transaction.held_keys_)
        lock_table_.at(key).holders.erase(transaction.id_);
    transaction.held_keys_.clear();
    transaction.pending_key_.reset();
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
