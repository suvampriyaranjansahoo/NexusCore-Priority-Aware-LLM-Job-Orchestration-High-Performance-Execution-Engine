#pragma once

#include "nexuscore/task_scheduler.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <mutex>
#include <thread>
#include <vector>

namespace nexuscore {

// Experimental scheduler with round-robin admission. Workers inspect their own
// queue first, then visit other queues in cyclic order. Priority/FIFO are local
// to each queue; there is no global priority or FIFO guarantee.
class WorkStealingScheduler {
public:
    explicit WorkStealingScheduler(
        std::size_t worker_count,
        std::size_t capacity = std::numeric_limits<std::size_t>::max(),
        bool collect_queue_wait = false);
    ~WorkStealingScheduler() noexcept;

    WorkStealingScheduler(const WorkStealingScheduler&) = delete;
    WorkStealingScheduler& operator=(const WorkStealingScheduler&) = delete;
    WorkStealingScheduler(WorkStealingScheduler&&) = delete;
    WorkStealingScheduler& operator=(WorkStealingScheduler&&) = delete;

    bool submit(Task task);
    void shutdown();
    SchedulerStats stats() const;
    std::vector<std::chrono::nanoseconds> queue_wait_samples() const;

private:
    friend struct WorkStealingTestAccess;

    struct Entry {
        Task task;
        std::uint64_t sequence{};
        std::chrono::steady_clock::time_point enqueued_at{};
    };

    struct QueueKey {
        int priority{};
        std::uint64_t sequence{};
    };

    struct QueueKeyCompare {
        bool operator()(const QueueKey& lhs, const QueueKey& rhs) const noexcept {
            if (lhs.priority != rhs.priority) {
                return lhs.priority > rhs.priority; // Higher priority sorts first.
            }
            return lhs.sequence < rhs.sequence; // FIFO for equal local priority.
        }
    };

    using Queue = std::map<QueueKey, Entry, QueueKeyCompare>;
    using QueueNode = Queue::node_type;

    struct WorkerQueue {
        std::mutex mutex;
        Queue tasks;
        std::vector<std::chrono::nanoseconds> waits;
        std::uint64_t next_sequence{0};
        bool closed{false};
    };

    bool submit_to_queue(std::size_t destination, Task task);
    bool take_task(std::size_t worker_index, Entry& entry) noexcept;
    void worker_loop(std::size_t worker_index) noexcept;
    [[noreturn]] static void fatal_internal_failure(const char* component) noexcept;

    const std::size_t capacity_;
    const bool collect_queue_wait_;
    std::vector<std::unique_ptr<WorkerQueue>> queues_;
    std::vector<std::thread> workers_;

    std::atomic<std::size_t> pending_{0};
    std::atomic<std::size_t> next_queue_{0};
    std::atomic<std::uint64_t> submitted_{0};
    std::atomic<std::uint64_t> completed_{0};
    std::atomic<std::uint64_t> failed_{0};

    mutable std::mutex state_mutex_;
    std::condition_variable condition_;
    std::mutex join_mutex_;
    bool stopping_{false};
};

} // namespace nexuscore
