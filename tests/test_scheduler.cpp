#include "nexuscore/task_scheduler.hpp"
#include "nexuscore/work_stealing_scheduler.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <iostream>
#include <memory>
#include <new>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace nexuscore {
struct TaskSchedulerTestAccess {
    static void fail_next_submit_at_stage(TaskScheduler& scheduler, unsigned int stage) {
        std::lock_guard<std::mutex> lock(scheduler.mutex_);
        scheduler.test_submit_failure_stage_ = stage;
    }
    static void advance_ageing(TaskScheduler& scheduler, TaskScheduler::Clock::duration delta) {
        std::lock_guard<std::mutex> lock(scheduler.mutex_);
        scheduler.promote_due_tasks(TaskScheduler::Clock::now() + delta);
    }
};

struct WorkStealingTestAccess {
    static bool submit_to_queue(WorkStealingScheduler& scheduler,
                                std::size_t queue, Task task) {
        return scheduler.submit_to_queue(queue, std::move(task));
    }
};
} // namespace nexuscore

namespace {
using namespace std::chrono_literals;

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <class Future>
void require_ready(Future& future, const char* message) {
    require(future.wait_for(5s) == std::future_status::ready, message);
}

void require_shared_accounting(const nexuscore::SchedulerStats& stats) {
    require(stats.submitted == stats.completed + stats.failed + stats.cancelled,
            "shared scheduler accepted-task accounting invariant failed");
}

void require_work_stealing_accounting(const nexuscore::SchedulerStats& stats) {
    require(stats.cancelled == 0, "work-stealing cancellation count must remain zero");
    require(stats.submitted == stats.completed + stats.failed,
            "work-stealing accepted-task accounting invariant failed");
}

struct LockCheckingCallable {
    nexuscore::TaskScheduler* scheduler{};
    std::shared_ptr<std::atomic<int>> destroyed;
    void operator()() const {}
    ~LockCheckingCallable() {
        if (scheduler != nullptr) {
            (void)scheduler->stats(); // Deadlocks if target destruction occurs under mutex_.
            if (destroyed) ++(*destroyed);
        }
    }
};

void test_transactional_submission_rollback_on_injected_failure() {
    for (unsigned int stage = 1; stage <= 3; ++stage) {
        nexuscore::TaskScheduler scheduler(1, 8, 1s);
        auto destruction_count = std::make_shared<std::atomic<int>>(0);
        LockCheckingCallable callable{&scheduler, destruction_count};
        nexuscore::Task task{0, nexuscore::Priority::Normal, "allocation-failure",
                             std::function<void()>(callable)};
        nexuscore::TaskSchedulerTestAccess::fail_next_submit_at_stage(scheduler, stage);

        bool allocation_failed = false;
        try {
            (void)scheduler.submit_cancellable(std::move(task));
        } catch (const std::bad_alloc&) {
            allocation_failed = true;
        }
        require(allocation_failed, "injected allocation failure was not observed");
        const auto after_rollback = scheduler.stats();
        require(after_rollback.submitted == 0 && after_rollback.completed == 0 &&
                after_rollback.failed == 0 && after_rollback.cancelled == 0,
                "failed submission changed committed counters");

        require(scheduler.submit({0, nexuscore::Priority::Normal, "after-rollback", [] {}}),
                "scheduler unusable after submission rollback");
        scheduler.shutdown();
        require(destruction_count->load() > 0,
                "callable destructor was not exercised by rollback test");
        require_shared_accounting(scheduler.stats());
    }
}

void test_zero_worker_configuration() {
    bool shared_threw = false;
    bool stealing_threw = false;
    try { nexuscore::TaskScheduler scheduler(0); }
    catch (const std::invalid_argument&) { shared_threw = true; }
    try { nexuscore::WorkStealingScheduler scheduler(0); }
    catch (const std::invalid_argument&) { stealing_threw = true; }
    require(shared_threw && stealing_threw, "zero-worker construction must throw");
}

void test_priority_ageing_policy_function() {
    require(nexuscore::TaskScheduler::effective_priority(
        nexuscore::Priority::Low, 0ms, 1s) == nexuscore::Priority::Low,
        "new task should not receive an ageing promotion");
    require(nexuscore::TaskScheduler::effective_priority(
        nexuscore::Priority::Low, 2500ms, 1s) == nexuscore::Priority::High,
        "ageing must promote one level per complete interval");
    require(nexuscore::TaskScheduler::effective_priority(
        nexuscore::Priority::Low, 10s, 1s) == nexuscore::Priority::Critical,
        "ageing must saturate at Critical");
    require(nexuscore::TaskScheduler::effective_priority(
        nexuscore::Priority::Low, 10s, 0ms) == nexuscore::Priority::Low,
        "zero interval must disable ageing");
}

void test_shared_priority_and_fifo() {
    nexuscore::TaskScheduler scheduler(1, 16, 0ms);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(scheduler.submit({0, nexuscore::Priority::Critical, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "priority blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "priority blocker did not start");

    std::string order;
    require(scheduler.submit({0, nexuscore::Priority::Low, "low", [&] { order += 'L'; }}),
            "low-priority task rejected");
    require(scheduler.submit({0, nexuscore::Priority::High, "high-a", [&] { order += 'A'; }}),
            "first high-priority task rejected");
    require(scheduler.submit({0, nexuscore::Priority::High, "high-b", [&] { order += 'B'; }}),
            "second high-priority task rejected");
    gate.set_value();
    scheduler.shutdown();
    require(order == "ABL", "priority/FIFO ordering incorrect");
    require_shared_accounting(scheduler.stats());
}

void test_actual_ageing_scheduling() {
    nexuscore::TaskScheduler scheduler(1, 16, 1h);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(scheduler.submit({0, nexuscore::Priority::Critical, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "ageing blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "ageing blocker did not start");

    std::string order;
    const auto aged = scheduler.submit_cancellable(
        {0, nexuscore::Priority::Low, "aged-low", [&] { order += 'A'; }});
    require(aged.has_value(), "ageing candidate rejected");
    require(scheduler.submit({0, nexuscore::Priority::Critical, "later-critical", [&] {
        order += 'C';
    }}), "critical comparison task rejected");

    // Promotion is applied to the actual queue nodes. The low task becomes Critical
    // and retains its original enqueue sequence, so it precedes the later Critical task.
    nexuscore::TaskSchedulerTestAccess::advance_ageing(scheduler, 5h);
    gate.set_value();
    scheduler.shutdown();
    require(order == "AC", "ageing did not affect actual dequeue order");
    require_shared_accounting(scheduler.stats());
}

void test_cancellation_before_start_and_scheduler_scope() {
    nexuscore::TaskScheduler first(1, 8, 0ms);
    nexuscore::TaskScheduler second(1, 8, 0ms);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(first.submit({0, nexuscore::Priority::Critical, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "cancellation blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "cancellation blocker did not start");

    std::atomic<int> ran{0};
    const auto handle = first.submit_cancellable(
        {0, nexuscore::Priority::Normal, "cancel-me", [&] { ++ran; }});
    require(handle.has_value(), "cancellable task rejected");
    require(!second.cancel(*handle), "foreign scheduler accepted another scheduler's handle");
    require(first.cancel(*handle), "queued task cancellation failed");
    require(!first.cancel(*handle), "cancelled handle succeeded a second time");

    gate.set_value();
    first.shutdown();
    second.shutdown();
    require(ran.load() == 0, "cancelled task executed");
    const auto stats = first.stats();
    require(stats.cancelled == 1 && stats.completed == 1 && stats.failed == 0,
            "cancellation accounting incorrect");
    require_shared_accounting(stats);
}

void test_cancellation_after_execution_starts() {
    nexuscore::TaskScheduler scheduler(1, 8, 0ms);
    std::promise<void> task_gate;
    std::promise<void> task_started;
    auto open = task_gate.get_future().share();
    const auto handle = scheduler.submit_cancellable(
        {0, nexuscore::Priority::Normal, "running", [&] {
            task_started.set_value();
            open.wait();
        }});
    require(handle.has_value(), "running cancellable task rejected");
    auto started_future = task_started.get_future();
    require_ready(started_future, "cancellable task did not start");
    require(!scheduler.cancel(*handle), "running task was incorrectly cancellable");
    task_gate.set_value();
    scheduler.shutdown();
    require(scheduler.stats().completed == 1, "running task did not complete");
}

void test_cancellation_after_ageing_promotion() {
    nexuscore::TaskScheduler scheduler(1, 8, 1s);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(scheduler.submit({0, nexuscore::Priority::Critical, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "age/cancel blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "age/cancel blocker did not start");
    const auto handle = scheduler.submit_cancellable(
        {0, nexuscore::Priority::Low, "age-then-cancel", [] {}});
    require(handle.has_value(), "age/cancel task rejected");
    nexuscore::TaskSchedulerTestAccess::advance_ageing(scheduler, 5s);
    require(scheduler.cancel(*handle), "cancellation index stale after promotion");
    gate.set_value();
    scheduler.shutdown();
    require(scheduler.stats().cancelled == 1, "promoted task cancellation not counted");
    require_shared_accounting(scheduler.stats());
}

void test_cancel_start_race_has_one_winner() {
    nexuscore::TaskScheduler scheduler(1, 8, 0ms);
    std::promise<void> blocker_gate;
    std::promise<void> blocker_started;
    auto open = blocker_gate.get_future().share();
    require(scheduler.submit({0, nexuscore::Priority::Critical, "blocker", [&] {
        blocker_started.set_value();
        open.wait();
    }}), "race blocker rejected");
    auto started_future = blocker_started.get_future();
    require_ready(started_future, "race blocker did not start");

    std::atomic<int> ran{0};
    const auto handle = scheduler.submit_cancellable(
        {0, nexuscore::Priority::Normal, "race-task", [&] { ++ran; }});
    require(handle.has_value(), "race task rejected");

    std::promise<void> race_start;
    auto race = race_start.get_future().share();
    std::atomic<bool> cancelled{false};
    std::thread canceller([&] {
        race.wait();
        cancelled.store(scheduler.cancel(*handle), std::memory_order_release);
    });
    std::thread releaser([&] {
        race.wait();
        blocker_gate.set_value();
    });
    race_start.set_value();
    canceller.join();
    releaser.join();
    scheduler.shutdown();

    const bool won_by_cancel = cancelled.load(std::memory_order_acquire);
    require((won_by_cancel && ran.load() == 0) || (!won_by_cancel && ran.load() == 1),
            "cancellation and execution both won or both lost");
    require_shared_accounting(scheduler.stats());
}

void test_bounded_waiting_queue() {
    nexuscore::TaskScheduler scheduler(1, 1, 0ms);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(scheduler.submit({0, nexuscore::Priority::Normal, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "bounded blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "bounded blocker did not start");
    require(scheduler.submit({1, nexuscore::Priority::Low, "queued-a", [] {}}),
            "first waiting task should fit");
    require(!scheduler.submit({2, nexuscore::Priority::Low, "queued-b", [] {}}),
            "queue capacity did not reject overflow");
    gate.set_value();
    scheduler.shutdown();
    require_shared_accounting(scheduler.stats());
}

void test_future_value_void_exception_move_only_and_rejection() {
    nexuscore::TaskScheduler scheduler(3, 32, 0ms);
    auto value = scheduler.async(nexuscore::Priority::Normal, [] { return 42; });
    auto void_result = scheduler.async(nexuscore::Priority::Low, [] {});
    auto failure = scheduler.async(nexuscore::Priority::High, []() -> int {
        throw std::logic_error("expected task failure");
    });
    auto owner = std::make_unique<int>(73);
    auto move_only = scheduler.async(nexuscore::Priority::Critical,
        [captured = std::move(owner)] { return *captured; });

    require(value.get() == 42, "future value result incorrect");
    void_result.get();
    require(move_only.get() == 73, "move-only callable result incorrect");
    bool caught = false;
    try { (void)failure.get(); }
    catch (const std::logic_error&) { caught = true; }
    require(caught, "future did not propagate the task exception");

    scheduler.shutdown();
    bool rejected = false;
    try { (void)scheduler.async(nexuscore::Priority::Normal, [] { return 1; }); }
    catch (const std::runtime_error&) { rejected = true; }
    require(rejected, "async submission after shutdown was not rejected");
    const auto stats = scheduler.stats();
    require(stats.submitted == 4 && stats.completed == 3 && stats.failed == 1,
            "async task accounting incorrect");
    require_shared_accounting(stats);
}

void test_multiple_producers_and_accounting() {
    nexuscore::TaskScheduler scheduler(4, 10000, 0ms);
    constexpr int producer_count = 4;
    constexpr int per_producer = 1500;
    std::atomic<int> ran{0};
    std::vector<std::thread> producers;
    for (int producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer] {
            for (int i = 0; i < per_producer; ++i) {
                const bool accepted = scheduler.submit({
                    static_cast<std::uint64_t>(producer * per_producer + i),
                    nexuscore::Priority::Normal, "producer-task", [&] { ++ran; }});
                if (!accepted) {
                    throw std::runtime_error("unexpected producer rejection");
                }
            }
        });
    }
    for (auto& producer : producers) producer.join();
    scheduler.shutdown();
    require(ran.load() == producer_count * per_producer,
            "concurrent producers lost tasks");
    require_shared_accounting(scheduler.stats());
}

void test_submission_racing_with_shutdown() {
    nexuscore::TaskScheduler scheduler(4, 20000, 0ms);
    constexpr int producer_count = 4;
    constexpr int attempts = 2000;
    std::atomic<int> accepted{0};
    std::atomic<int> ran{0};
    std::promise<void> continue_producing;
    auto start = continue_producing.get_future().share();
    std::vector<std::promise<void>> first_submitted(producer_count);
    std::vector<std::future<void>> first_submitted_futures;
    first_submitted_futures.reserve(producer_count);
    for (auto& signal : first_submitted) first_submitted_futures.push_back(signal.get_future());

    std::vector<std::thread> producers;
    for (int producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer] {
            const bool first = scheduler.submit({
                static_cast<std::uint64_t>(producer * attempts),
                nexuscore::Priority::Normal, "shutdown-race-first", [&] { ++ran; }});
            if (!first) throw std::runtime_error("first producer task unexpectedly rejected");
            ++accepted;
            first_submitted[static_cast<std::size_t>(producer)].set_value();
            start.wait();
            for (int i = 1; i < attempts; ++i) {
                if (scheduler.submit({
                    static_cast<std::uint64_t>(producer * attempts + i),
                    nexuscore::Priority::Normal, "shutdown-race", [&] { ++ran; }})) {
                    ++accepted;
                }
            }
        });
    }
    for (auto& future : first_submitted_futures) require_ready(future, "producer did not submit initial task");
    continue_producing.set_value();
    scheduler.shutdown();
    for (auto& producer : producers) producer.join();
    require(accepted.load() >= producer_count, "race did not admit its synchronized initial tasks");
    require(ran.load() == accepted.load(), "shutdown race lost an accepted task");
    require(scheduler.stats().submitted == static_cast<std::uint64_t>(accepted.load()),
            "shutdown-race submission count inconsistent");
    require_shared_accounting(scheduler.stats());
}

void test_concurrent_shutdown_callers_and_self_request() {
    nexuscore::TaskScheduler scheduler(3, 1000, 0ms);
    std::atomic<int> ran{0};
    for (int i = 0; i < 300; ++i) {
        require(scheduler.submit({0, nexuscore::Priority::Normal, "drain", [&] { ++ran; }}),
                "shutdown drain task rejected");
    }
    std::thread first([&] { scheduler.shutdown(); });
    std::thread second([&] { scheduler.shutdown(); });
    first.join();
    second.join();
    require(ran.load() == 300, "concurrent shutdown did not drain work");
    require_shared_accounting(scheduler.stats());

    nexuscore::TaskScheduler self_stop(2);
    std::promise<void> requested;
    require(self_stop.submit({0, nexuscore::Priority::Normal, "self-stop", [&] {
        self_stop.shutdown();
        requested.set_value();
    }}), "worker shutdown request task rejected");
    auto requested_future = requested.get_future();
    require_ready(requested_future, "worker did not request shutdown");
    self_stop.shutdown(); // External owner joins every worker.
    require(self_stop.stats().completed == 1, "self-requested shutdown lost the task");
}

void test_high_volume_stress() {
    nexuscore::TaskScheduler scheduler(8, 50000, 0ms);
    constexpr int count = 25000;
    std::atomic<int> ran{0};
    for (int i = 0; i < count; ++i) {
        require(scheduler.submit({static_cast<std::uint64_t>(i),
            static_cast<nexuscore::Priority>((i % 4) + 1), "stress", [&] { ++ran; }}),
            "stress task rejected");
    }
    scheduler.shutdown();
    require(ran.load() == count, "high-volume stress lost tasks");
    require_shared_accounting(scheduler.stats());
}

void test_work_stealing_one_worker_bounded_and_exceptions() {
    bool zero_threw = false;
    try { nexuscore::WorkStealingScheduler invalid(0); }
    catch (const std::invalid_argument&) { zero_threw = true; }
    require(zero_threw, "work stealing accepted zero workers");

    nexuscore::WorkStealingScheduler single(1, 1);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(single.submit({0, nexuscore::Priority::Normal, "blocker", [&] {
        started.set_value();
        open.wait();
    }}), "work-stealing blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "work-stealing blocker did not start");
    require(single.submit({1, nexuscore::Priority::Low, "queued", [] {}}),
            "work-stealing bounded slot unavailable");
    require(!single.submit({2, nexuscore::Priority::Low, "overflow", [] {}}),
            "work-stealing capacity not enforced");
    gate.set_value();
    single.shutdown();
    require_work_stealing_accounting(single.stats());

    nexuscore::WorkStealingScheduler failures(2);
    require(failures.submit({0, nexuscore::Priority::Normal, "throw", [] {
        throw std::runtime_error("expected");
    }}), "work-stealing throwing task rejected");
    require(failures.submit({1, nexuscore::Priority::Normal, "ok", [] {}}),
            "work-stealing normal task rejected");
    failures.shutdown();
    require(failures.stats().failed == 1 && failures.stats().completed == 1,
            "work-stealing exception accounting incorrect");
    require_work_stealing_accounting(failures.stats());
}

void test_work_stealing_local_priority_and_fifo() {
    nexuscore::WorkStealingScheduler scheduler(1, 16, false);
    std::promise<void> gate;
    std::promise<void> started;
    auto open = gate.get_future().share();
    require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
        {0, nexuscore::Priority::Critical, "blocker", [&] {
            started.set_value();
            open.wait();
        }}), "work-stealing priority blocker rejected");
    auto started_future = started.get_future();
    require_ready(started_future, "work-stealing priority blocker did not start");

    std::string order;
    require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
        {0, nexuscore::Priority::Low, "low", [&] { order += 'L'; }}),
        "work-stealing low task rejected");
    require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
        {0, nexuscore::Priority::High, "high-a", [&] { order += 'A'; }}),
        "work-stealing first high task rejected");
    require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
        {0, nexuscore::Priority::High, "high-b", [&] { order += 'B'; }}),
        "work-stealing second high task rejected");
    gate.set_value();
    scheduler.shutdown();
    require(order == "ABL", "work-stealing local priority/FIFO order incorrect");
    require_work_stealing_accounting(scheduler.stats());
}

void test_work_stealing_idle_worker_steals_from_busy_queue() {
    nexuscore::WorkStealingScheduler scheduler(2, 100, false);
    std::promise<void> blocker_gate;
    std::promise<void> blocker_started;
    auto open = blocker_gate.get_future().share();
    std::thread::id blocker_thread;
    require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
        {0, nexuscore::Priority::Critical, "queue-zero-blocker", [&] {
            blocker_thread = std::this_thread::get_id();
            blocker_started.set_value();
            open.wait();
        }}), "direct queue blocker rejected");
    auto started_future = blocker_started.get_future();
    require_ready(started_future, "no worker took the designated queue");

    std::atomic<int> completed{0};
    std::atomic<int> stolen{0};
    std::promise<void> first_stolen;
    for (int i = 0; i < 20; ++i) {
        require(nexuscore::WorkStealingTestAccess::submit_to_queue(scheduler, 0,
            {static_cast<std::uint64_t>(i), nexuscore::Priority::Normal, "stealable", [&] {
                if (std::this_thread::get_id() != blocker_thread) {
                    if (stolen.fetch_add(1) == 0) first_stolen.set_value();
                }
                ++completed;
            }}), "stealable task rejected");
    }
    auto stolen_future = first_stolen.get_future();
    require_ready(stolen_future, "idle worker failed to steal from the busy queue");
    blocker_gate.set_value();
    scheduler.shutdown();
    require(completed.load() == 20 && stolen.load() > 0,
            "work-stealing execution/steal accounting incorrect");
    require_work_stealing_accounting(scheduler.stats());
}

void test_work_stealing_concurrent_producers_shutdown_and_uneven_work() {
    nexuscore::WorkStealingScheduler scheduler(4, 10000, false);
    constexpr int producer_count = 4;
    constexpr int per_producer = 1000;
    std::atomic<int> ran{0};
    std::vector<std::thread> producers;
    for (int p = 0; p < producer_count; ++p) {
        producers.emplace_back([&, p] {
            for (int i = 0; i < per_producer; ++i) {
                const int cost = (i % 9 == 0) ? 15000 : 1500;
                if (!scheduler.submit({static_cast<std::uint64_t>(p * per_producer + i),
                    (i % 3 == 0) ? nexuscore::Priority::High : nexuscore::Priority::Normal,
                    "uneven-work", [&ran, cost] {
                        volatile std::uint64_t value = 1;
                        for (int n = 0; n < cost; ++n) value = value * 33U + 17U;
                        (void)value;
                        ++ran;
                    }})) {
                    throw std::runtime_error("work-stealing producer unexpectedly rejected");
                }
            }
        });
    }
    for (auto& producer : producers) producer.join();
    scheduler.shutdown();
    require(ran.load() == producer_count * per_producer,
            "work-stealing concurrent producers lost work");
    require_work_stealing_accounting(scheduler.stats());
}

void test_work_stealing_submission_racing_with_shutdown() {
    nexuscore::WorkStealingScheduler scheduler(4, 20000, false);
    constexpr int producer_count = 4;
    constexpr int attempts = 1500;
    std::atomic<int> accepted{0};
    std::atomic<int> ran{0};
    std::promise<void> continue_producing;
    auto start = continue_producing.get_future().share();
    std::vector<std::promise<void>> first_submitted(producer_count);
    std::vector<std::future<void>> first_submitted_futures;
    first_submitted_futures.reserve(producer_count);
    for (auto& signal : first_submitted) first_submitted_futures.push_back(signal.get_future());

    std::vector<std::thread> producers;
    for (int producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer] {
            const bool first = scheduler.submit({
                static_cast<std::uint64_t>(producer * attempts),
                nexuscore::Priority::Normal, "work-stealing-shutdown-first", [&] { ++ran; }});
            if (!first) throw std::runtime_error("first work-stealing task unexpectedly rejected");
            ++accepted;
            first_submitted[static_cast<std::size_t>(producer)].set_value();
            start.wait();
            for (int i = 1; i < attempts; ++i) {
                if (scheduler.submit({
                    static_cast<std::uint64_t>(producer * attempts + i),
                    nexuscore::Priority::Normal, "work-stealing-shutdown-race", [&] { ++ran; }})) {
                    ++accepted;
                }
            }
        });
    }
    for (auto& future : first_submitted_futures) require_ready(future, "work-stealing producer did not submit initial task");
    continue_producing.set_value();
    scheduler.shutdown();
    for (auto& producer : producers) producer.join();
    require(accepted.load() >= producer_count,
            "work-stealing race did not admit synchronized initial tasks");
    require(ran.load() == accepted.load(),
            "work-stealing shutdown race lost an accepted task");
    require(scheduler.stats().submitted == static_cast<std::uint64_t>(accepted.load()),
            "work-stealing shutdown race submission count inconsistent");
    require_work_stealing_accounting(scheduler.stats());
}

void test_work_stealing_concurrent_shutdown() {
    nexuscore::WorkStealingScheduler scheduler(4, 10000, false);
    std::atomic<int> ran{0};
    for (int i = 0; i < 2000; ++i) {
        require(scheduler.submit({static_cast<std::uint64_t>(i),
            nexuscore::Priority::Normal, "parallel-drain", [&] { ++ran; }}),
            "work-stealing drain submission failed");
    }
    std::thread first([&] { scheduler.shutdown(); });
    std::thread second([&] { scheduler.shutdown(); });
    first.join();
    second.join();
    require(ran.load() == 2000, "work-stealing concurrent shutdown lost tasks");
    require_work_stealing_accounting(scheduler.stats());

    nexuscore::WorkStealingScheduler self_stop(2);
    std::promise<void> requested;
    require(self_stop.submit({0, nexuscore::Priority::Normal, "work-stealing-self-stop", [&] {
        self_stop.shutdown();
        requested.set_value();
    }}), "work-stealing self-stop task rejected");
    auto requested_future = requested.get_future();
    require_ready(requested_future, "work-stealing task did not request shutdown");
    self_stop.shutdown();
    require(self_stop.stats().completed == 1,
            "work-stealing self-requested shutdown lost the task");
    require_work_stealing_accounting(self_stop.stats());
}

} // namespace

int main() {
    try {
        test_zero_worker_configuration();
        test_transactional_submission_rollback_on_injected_failure();
        test_priority_ageing_policy_function();
        test_shared_priority_and_fifo();
        test_actual_ageing_scheduling();
        test_cancellation_before_start_and_scheduler_scope();
        test_cancellation_after_execution_starts();
        test_cancellation_after_ageing_promotion();
        test_cancel_start_race_has_one_winner();
        test_bounded_waiting_queue();
        test_future_value_void_exception_move_only_and_rejection();
        test_multiple_producers_and_accounting();
        test_submission_racing_with_shutdown();
        test_concurrent_shutdown_callers_and_self_request();
        test_high_volume_stress();
        test_work_stealing_one_worker_bounded_and_exceptions();
        test_work_stealing_local_priority_and_fifo();
        test_work_stealing_idle_worker_steals_from_busy_queue();
        test_work_stealing_concurrent_producers_shutdown_and_uneven_work();
        test_work_stealing_concurrent_shutdown();
        test_work_stealing_submission_racing_with_shutdown();
    } catch (const std::exception& error) {
        std::cerr << "Test failure: " << error.what() << '\n';
        return 1;
    }

    std::cout << "All NexusCore scheduler tests passed.\n";
    return 0;
}
