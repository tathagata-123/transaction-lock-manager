#include "lock_manager.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <map>
#include <thread>

struct DemoInspection {
    static auto resource(LockManager& manager, const std::string& key) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        return manager.lock_table_.at(key);
    }
    static auto data(LockManager& manager) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        return manager.data_;
    }
    static bool released(LockManager& manager, TransactionId id) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        for (const auto& entry : manager.lock_table_) {
            if (entry.second.holders.count(id))
                return false;
            for (const auto& request : entry.second.waiting_queue)
                if (request.transaction_id == id)
                    return false;
        }
        return true;
    }
};
using Inspect = DemoInspection;

void require(bool condition, const char* message) {
    if (!condition) {
        std::cerr << "Demo failed: " << message << std::endl;
        std::_Exit(EXIT_FAILURE);
    }
}

template<class Predicate>
void await(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
        require(std::chrono::steady_clock::now() < deadline, "observation/gate deadline");
        std::this_thread::yield();
    }
}

void finish(std::future<void>& thread) {
    require(thread.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "worker deadline");
    thread.get();
}

const char* mode_name(LockMode mode) { return mode == LockMode::SHARED ? "SHARED" : "EXCLUSIVE"; }

void show_resource(LockManager& manager, const std::string& key) {
    const auto state = Inspect::resource(manager, key); // Copy before printing; no metadata mutex held.
    const std::map<TransactionId, LockMode> holders(state.holders.begin(), state.holders.end());
    std::cout << key << " holders:";
    for (const auto& holder : holders)
        std::cout << " T" << holder.first << ':' << mode_name(holder.second);
    std::cout << "; queue:";
    for (const auto& request : state.waiting_queue)
        std::cout << " T" << request.transaction_id << ':' << mode_name(request.mode);
    std::cout << '\n';
}

void concurrent_readers() {
    std::cout << "Scenario 1: Concurrent shared locks\n\n";
    LockManager manager({{"A", 10}});
    std::atomic<bool> release{false};
    std::atomic<TransactionId> first_id{0}, second_id{0};
    auto first = std::async(std::launch::async, [&] {
        auto t = manager.begin();
        first_id = t.id();
        require(manager.read(t, "A") == 10, "first read");
        await([&] { return release.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").holders.size() == 1; });
    auto second = std::async(std::launch::async, [&] {
        auto t = manager.begin();
        second_id = t.id();
        require(manager.read(t, "A") == 10, "second read");
        await([&] { return release.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").holders.size() == 2; });
    const auto state = Inspect::resource(manager, "A");
    require(state.holders.at(first_id) == LockMode::SHARED && state.holders.at(second_id) == LockMode::SHARED,
            "simultaneous shared ownership");
    std::cout << 'T' << first_id << " acquired SHARED(A)\nT" << second_id << " acquired SHARED(A)\n\n"
              << "Both transactions simultaneously hold shared locks.\n";
    release = true;
    finish(first);
    finish(second);
    require(Inspect::resource(manager, "A").holders.empty(), "reader completion");
    std::cout << "Both transactions completed successfully.\n";
}

void fair_admission() {
    std::cout << "\nScenario 2: Fair lock admission\n\n";
    LockManager manager({{"A", 10}});
    auto first = manager.begin();
    manager.acquire(first, "A", LockMode::SHARED);
    std::atomic<TransactionId> writer_id{0}, reader_id{0};
    std::atomic<bool> release_writer{false}, release_reader{false};
    auto writer = std::async(std::launch::async, [&] {
        auto t = manager.begin();
        writer_id = t.id();
        manager.acquire(t, "A", LockMode::EXCLUSIVE);
        await([&] { return release_writer.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").waiting_queue.size() == 1; });
    auto reader = std::async(std::launch::async, [&] {
        auto t = manager.begin();
        reader_id = t.id();
        manager.acquire(t, "A", LockMode::SHARED);
        await([&] { return release_reader.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").waiting_queue.size() == 2; });
    const auto queued = Inspect::resource(manager, "A");
    require(queued.holders.size() == 1 && queued.holders.at(first.id()) == LockMode::SHARED &&
            queued.waiting_queue[0].transaction_id == writer_id && queued.waiting_queue[1].transaction_id == reader_id,
            "writer before late reader");
    show_resource(manager, "A");
    std::cout << 'T' << reader_id << " cannot bypass T" << writer_id
              << ", even though SHARED is compatible with T" << first.id() << "'s SHARED lock.\n";
    manager.commit(first);
    await([&] { return Inspect::resource(manager, "A").holders.count(writer_id) == 1; });
    const auto granted = Inspect::resource(manager, "A");
    require(granted.holders.size() == 1 && granted.holders.at(writer_id) == LockMode::EXCLUSIVE &&
            granted.waiting_queue.size() == 1 && granted.waiting_queue.front().transaction_id == reader_id,
            "exclusive writer holds; late reader waits");
    std::cout << 'T' << writer_id << " acquired EXCLUSIVE(A) after T" << first.id() << " completed.\n";
    show_resource(manager, "A");
    release_writer = true;
    await([&] { return Inspect::resource(manager, "A").holders.count(reader_id) == 1; });
    std::cout << 'T' << reader_id << " acquired SHARED(A) after T" << writer_id << " completed.\n";
    show_resource(manager, "A");
    release_reader = true;
    finish(writer);
    finish(reader);
}

void deadlock_rollback() {
    std::cout << "\nScenario 3: Deadlock detection and transactional rollback\n\n";
    LockManager manager({{"A", 10}, {"B", 20}});
    const auto initial = Inspect::data(manager);
    std::cout << "Initial committed values: A = " << initial.at("A") << ", B = " << initial.at("B") << '\n';
    std::atomic<TransactionId> survivor_id{0};
    std::atomic<bool> request_b{false}, publish{false};
    std::atomic<int> observed_b{-1};
    auto survivor = std::async(std::launch::async, [&] {
        auto t = manager.begin();
        survivor_id = t.id();
        manager.write(t, "A", 11);
        await([&] { return request_b.load(); });
        manager.acquire(t, "B", LockMode::EXCLUSIVE);
        observed_b = manager.read(t, "B");
        await([&] { return publish.load(); });
        manager.write(t, "B", 21);
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").holders.count(survivor_id) == 1; });
    auto victim = manager.begin();
    manager.write(victim, "B", 99);
    request_b = true;
    await([&] {
        const auto state = Inspect::resource(manager, "B");
        return state.waiting_queue.size() == 1 && state.waiting_queue.front().transaction_id == survivor_id;
    });
    std::cout << 'T' << survivor_id << " staged A = 11; T" << victim.id() << " staged B = 99.\n";
    show_resource(manager, "A");
    show_resource(manager, "B");
    std::cout << 'T' << victim.id() << " requests EXCLUSIVE(A).\n";
    try {
        manager.acquire(victim, "A", LockMode::EXCLUSIVE);
        require(false, "expected deadlock");
    } catch (const DeadlockError& error) {
        require(error.victim_id() == victim.id(), "requester selected as victim");
        std::cout << "Pre-cleanup wait-for graph (from DeadlockError):\n";
        const std::map<TransactionId, std::unordered_set<TransactionId>> graph(error.graph().begin(), error.graph().end());
        for (const auto& vertex : graph)
            for (auto blocker : vertex.second)
                std::cout << "T" << vertex.first << " -> T" << blocker << '\n';
        std::cout << "Detected cycle:";
        for (std::size_t index = 0; index < error.cycle().size(); ++index)
            std::cout << (index ? " -> T" : " T") << error.cycle()[index];
        std::cout << "\nSelected victim: T" << error.victim_id() << '\n';
    }
    require(Inspect::released(manager, victim.id()), "victim locks and pending request removed");
    std::cout << 'T' << victim.id() << " aborted; its locks and pending request were removed.\n";
    await([&] { return observed_b.load() != -1; });
    require(observed_b == 20 && Inspect::data(manager).at("B") == 20, "victim write discarded");
    std::cout << 'T' << survivor_id << " acquired EXCLUSIVE(B) and read B = " << observed_b
              << ". Victim's staged B = 99 was discarded.\n";
    publish = true;
    finish(survivor);
    const auto final = Inspect::data(manager);
    require(final.at("A") == 11 && final.at("B") == 21, "survivor commit");
    std::cout << "Final committed values:\nA = " << final.at("A") << "\nB = " << final.at("B") << '\n';
}

int main() {
    // This outer worker deadline also covers unexpected blocking in a scenario's coordinator.
    auto scenarios = std::async(std::launch::async, [] {
        concurrent_readers();
        fair_admission();
        deadlock_rollback();
    });
    try {
        finish(scenarios);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        require(false, "unexpected exception");
    } catch (...) {
        require(false, "unknown exception");
    }
}
