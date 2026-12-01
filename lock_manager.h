#ifndef LOCK_MANAGER_H
#define LOCK_MANAGER_H

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using TransactionId = std::uint64_t;
enum class LockMode { SHARED, EXCLUSIVE };
enum class TransactionState { ACTIVE, COMMITTED, ABORTED };

class LockManager;

// Use each handle from one calling thread. Finish it before destruction;
// its originating manager must outlive the handle and all threads using it.
// At most one blocking acquisition may be outstanding per transaction.
class Transaction {
public:
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    Transaction(Transaction&&) = delete;
    Transaction& operator=(Transaction&&) = delete;
    TransactionId id() const { return id_; }

private:
    friend class LockManager;
    Transaction(TransactionId id, const LockManager* manager)
        : id_(id), manager_(manager) {}

    const TransactionId id_;
    const LockManager* const manager_;
    TransactionState state_ = TransactionState::ACTIVE;
    std::unordered_set<std::string> held_keys_;
    std::optional<std::string> pending_key_;
    std::unordered_map<std::string, int> staged_writes_;
};

class LockManager {
public:
    explicit LockManager(std::unordered_map<std::string, int> initial_data);
    Transaction begin();
    void acquire(Transaction& transaction, const std::string& key, LockMode mode);
    void commit(Transaction& transaction);
    void abort(Transaction& transaction);

private:
    struct LockRequest {
        TransactionId transaction_id;
        LockMode mode;
    };
    struct Resource {
        std::unordered_map<TransactionId, LockMode> holders;
        std::vector<LockRequest> waiting_queue;
    };

    static bool compatible(LockMode first, LockMode second);
    // All _locked helpers require mutex_. Logical locks survive API calls.
    void validate_transaction_locked(const Transaction& transaction) const;
    std::unordered_set<TransactionId> blockers_locked(
        const Resource& resource, TransactionId transaction_id, LockMode mode) const;
    bool grant_locked(Transaction& transaction, const std::string& key, LockMode mode);
    void acquire_locked(Transaction& transaction, const std::string& key, LockMode mode,
                        std::unique_lock<std::mutex>& lock);
    void finish_locked(Transaction& transaction, TransactionState terminal_state);

    std::unordered_map<std::string, int> data_;
    std::unordered_map<std::string, Resource> lock_table_;
    TransactionId next_id_ = 1;
    std::mutex mutex_;
    std::condition_variable condition_;
};

#endif
