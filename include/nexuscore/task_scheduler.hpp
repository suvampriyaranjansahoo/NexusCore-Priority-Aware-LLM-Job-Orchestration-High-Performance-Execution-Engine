#pragma once

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

namespace nexuscore {

enum class Priority : int {
    Low = 1,
    Normal = 2,
    High = 3,
    Critical = 4
};

// Application-owned task metadata. The scheduler does not interpret id/name.
struct Task {
    std::uint64_t id{};
    Priority priority{Priority::Normal};
    std::string name;
    std::function<void()> work;
};

struct SchedulerStats {
    std::uint64_t submitted{};
    std::uint64_t completed{};
    std::uint64_t failed{};
    std::uint64_t cancelled{};
};

class TaskScheduler;

// Copyable opaque token. A token is valid only for the scheduler that created it.
class TaskHandle {
public:
    TaskHandle() = default;

private:
    TaskHandle(std::weak_ptr<const void> owner, std::uint64_t value) noexcept
        : owner_(std::move(owner)), value_(value) {}

    std::weak_ptr<const void> owner_;
    std::uint64_t value_{};
    friend class TaskScheduler;
};

class TaskScheduler {
public:
    using Clock = std::chrono::steady_clock;

    explicit TaskScheduler(
        std::size_t worker_count,
        std::size_t capacity = std::numeric_limits<std::size_t>::max(),
        std::chrono::milliseconds aging_interval = std::chrono::seconds(2),
        bool collect_queue_wait = false);
    ~TaskScheduler() noexcept;

    TaskScheduler(const TaskScheduler&) = delete;
    TaskScheduler& operator=(const TaskScheduler&) = delete;
    TaskScheduler(TaskScheduler&&) = delete;
    TaskScheduler& operator=(TaskScheduler&&) = delete;

    // False means empty callable, bounded queue full, or scheduler stopping.
    bool submit(Task task);

    // Accepted tasks receive a scheduler-scoped handle. Handle cancellation succeeds
    // only while queued. A running C++ function is never forcibly interrupted.
    std::optional<TaskHandle> submit_cancellable(Task task);
    bool cancel(const TaskHandle& handle);

    // Rejected async submissions throw std::runtime_error. Once accepted, a task's
    // future receives either its value or its exception unless the process fails.
    template <class F>
    auto async(Priority priority, F&& function)
        -> std::future<std::invoke_result_t<std::decay_t<F>&>> {
        using Callable = std::decay_t<F>;
        using Result = std::invoke_result_t<Callable&>;

        auto promise = std::make_shared<std::promise<Result>>();
        auto future = promise->get_future();
        auto callable = std::make_shared<Callable>(std::forward<F>(function));

        Task task;
        task.priority = priority;
        task.name = "async";
        task.work = [promise, callable]() mutable {
            try {
                if constexpr (std::is_void_v<Result>) {
                    std::invoke(*callable);
                    promise->set_value();
                } else {
                    promise->set_value(std::invoke(*callable));
                }
            } catch (...) {
                const auto error = std::current_exception();
                try {
                    promise->set_exception(error);
                } catch (...) {
                    // A promise-state failure is an internal invariant violation;
                    // preserve the original task exception for worker accounting.
                }
                std::rethrow_exception(error);
            }
        };

        if (!submit(std::move(task))) {
            throw std::runtime_error("NexusCore rejected the asynchronous task");
        }
        return future;
    }

    // Stops admission and drains all accepted queued work. A worker may request
    // shutdown; an external owner must subsequently call shutdown/destruct to join.
    void shutdown();

    SchedulerStats stats() const;
    std::vector<std::chrono::nanoseconds> queue_wait_samples() const;

    static Priority effective_priority(
        Priority base_priority,
        Clock::duration waited,
        std::chrono::milliseconds aging_interval) noexcept;

private:
    friend struct TaskSchedulerTestAccess;

    struct Entry {
        Task task;
        std::uint64_t handle_value{};
        std::uint64_t sequence{};
        Clock::time_point enqueued_at{};
        Priority effective_priority{Priority::Normal};
    };

    struct AgingEvent {
        std::uint64_t handle_value{};
        std::uint64_t sequence{};
        Priority from_priority{Priority::Normal};
    };

    struct SequenceLess {
        bool operator()(std::uint64_t lhs, std::uint64_t rhs) const noexcept {
            return lhs < rhs;
        }
    };
    struct AgingTimeLess {
        bool operator()(Clock::time_point lhs, Clock::time_point rhs) const noexcept {
            return lhs < rhs;
        }
    };

    using Queue = std::map<std::uint64_t, Entry, SequenceLess>;
    using QueueNode = Queue::node_type;
    using AgingSchedule = std::multimap<Clock::time_point, AgingEvent, AgingTimeLess>;
    using AgingIterator = AgingSchedule::iterator;

    struct TaskIndex {
        std::size_t bucket{};
        std::uint64_t sequence{};
        AgingIterator aging_iterator{};
        bool has_aging_event{false};
    };

    static int priority_value(Priority priority) noexcept;
    static std::size_t priority_index(Priority priority) noexcept;
    void promote_due_tasks(Clock::time_point now);
    void worker_loop() noexcept;
    [[noreturn]] static void fatal_internal_failure(const char* component) noexcept;

    mutable std::mutex mutex_;
    std::condition_variable condition_;
    std::array<Queue, 4> queues_;
    AgingSchedule aging_events_;
    std::unordered_map<std::uint64_t, TaskIndex> task_index_;
    std::size_t queued_count_{0};
    std::vector<std::thread> workers_;
    std::mutex join_mutex_;

    const std::size_t capacity_;
    const std::chrono::milliseconds aging_interval_;
    const bool collect_queue_wait_;
    const std::shared_ptr<const void> identity_;

    std::uint64_t next_sequence_{0};
    std::uint64_t next_task_id_{1};
    SchedulerStats stats_{};
    std::vector<std::chrono::nanoseconds> queue_wait_samples_;
    bool stopping_{false};
    unsigned int test_submit_failure_stage_{0}; // Activated only through the private test seam.
};

} // namespace nexuscore
