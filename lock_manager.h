#ifndef LOCK_MANAGER_H
#define LOCK_MANAGER_H

#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using TransactionId = std::uint64_t;
using WaitForGraph = std::unordered_map<TransactionId, std::unordered_set<TransactionId>>;
enum class LockMode { SHARED, EXCLUSIVE };
enum class TransactionState { ACTIVE, COMMITTED, ABORTED };

class DeadlockError : public std::runtime_error {
public:
    DeadlockError(TransactionId victim_id, std::vector<TransactionId> cycle, WaitForGraph graph);
    TransactionId victim_id() const { return victim_id_; }
    const std::vector<TransactionId>& cycle() const { return cycle_; }
    const WaitForGraph& graph() const { return graph_; }

private:
    TransactionId victim_id_;
    std::vector<TransactionId> cycle_;
    WaitForGraph graph_;
};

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
    friend struct TestInspection;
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
    // Reads and writes retain their logical locks until commit or abort.
    // For read-modify-write, acquire EXCLUSIVE before reading; upgrades are unsupported.
    int read(Transaction& transaction, const std::string& key);
    void write(Transaction& transaction, const std::string& key, int value);
    void commit(Transaction& transaction);
    void abort(Transaction& transaction);

private:
    friend struct TestInspection;
    friend struct DemoInspection;
    struct LockRequest {
        TransactionId transaction_id;
        LockMode mode;
    };
    struct Resource {
        std::unordered_map<TransactionId, LockMode> holders;
        std::vector<LockRequest> waiting_queue;
    };
    enum class VisitState { WHITE, GRAY, BLACK };

    static bool compatible(LockMode first, LockMode second);
    static bool visit_cycle(TransactionId vertex, const WaitForGraph& graph,
                            std::unordered_map<TransactionId, VisitState>& states,
                            std::vector<TransactionId>& path, std::vector<TransactionId>& cycle);
    static std::vector<TransactionId> find_cycle(const WaitForGraph& graph);
    // All _locked helpers require mutex_. Logical locks survive API calls.
    void validate_transaction_locked(const Transaction& transaction) const;
    std::unordered_set<TransactionId> blockers_locked(
        const Resource& resource, TransactionId transaction_id, LockMode mode) const;
    WaitForGraph build_wait_for_graph_locked() const;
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
