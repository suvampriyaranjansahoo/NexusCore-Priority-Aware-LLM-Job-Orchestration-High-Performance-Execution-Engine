#include "nexuscore/work_stealing_scheduler.hpp"

#include <cstdio>
#include <exception>
#include <stdexcept>
#include <utility>

namespace nexuscore {
namespace {
thread_local const WorkStealingScheduler* current_work_stealing_scheduler = nullptr;

int normalized_priority(Priority priority) noexcept {
    const int value = static_cast<int>(priority);
    return value < static_cast<int>(Priority::Low)
        ? static_cast<int>(Priority::Low)
        : (value > static_cast<int>(Priority::Critical)
            ? static_cast<int>(Priority::Critical) : value);
}
} // namespace

WorkStealingScheduler::WorkStealingScheduler(
    std::size_t worker_count,
    std::size_t capacity,
    bool collect_queue_wait)
    : capacity_(capacity), collect_queue_wait_(collect_queue_wait) {
    if (worker_count == 0) {
        throw std::invalid_argument("worker_count must be greater than zero");
    }

    queues_.reserve(worker_count);
    for (std::size_t i = 0; i < worker_count; ++i) {
        queues_.push_back(std::make_unique<WorkerQueue>());
    }

    workers_.reserve(worker_count);
    try {
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back(&WorkStealingScheduler::worker_loop, this, i);
        }
    } catch (...) {
        shutdown();
        throw;
    }
}

WorkStealingScheduler::~WorkStealingScheduler() noexcept {
    if (current_work_stealing_scheduler == this) {
        fatal_internal_failure("WorkStealingScheduler destroyed from one of its own tasks");
    }
    try {
        shutdown();
    } catch (...) {
        fatal_internal_failure("WorkStealingScheduler destructor/shutdown");
    }
}

bool WorkStealingScheduler::submit(Task task) {
    if (!task.work) {
        return false;
    }
    const auto destination = next_queue_.fetch_add(1, std::memory_order_relaxed)
        % queues_.size();
    return submit_to_queue(destination, std::move(task));
}

bool WorkStealingScheduler::submit_to_queue(std::size_t destination, Task task) {
    if (!task.work || destination >= queues_.size()) {
        return false;
    }

    auto& queue = *queues_[destination];
    Entry staged{std::move(task), 0, std::chrono::steady_clock::now()};
    std::size_t pending_value = 0;
    {
        std::lock_guard<std::mutex> lock(queue.mutex);
        if (queue.closed || queue.next_sequence == std::numeric_limits<std::uint64_t>::max()) {
            return false;
        }

        pending_value = pending_.load(std::memory_order_relaxed);
        do {
            if (pending_value >= capacity_) {
                return false;
            }
        } while (!pending_.compare_exchange_weak(
            pending_value, pending_value + 1,
            std::memory_order_acq_rel, std::memory_order_relaxed));

        const auto sequence = queue.next_sequence;
        const QueueKey key{normalized_priority(staged.task.priority), sequence};
        staged.sequence = sequence;
        try {
            const auto inserted = queue.tasks.emplace(key, std::move(staged));
            if (!inserted.second) {
                throw std::logic_error("duplicate work-stealing queue sequence");
            }
        } catch (...) {
            --pending_; // Release exactly the reservation made above.
            throw;
        }

        ++queue.next_sequence;
        ++submitted_;
    }

    // Handshake with sleepers under state_mutex_ prevents a missed notification:
    // workers inspect pending_ again while holding that mutex before sleeping.
    {
        std::lock_guard<std::mutex> state_lock(state_mutex_);
    }
    condition_.notify_one();
    return true;
}

bool WorkStealingScheduler::take_task(std::size_t worker_index, Entry& entry) noexcept {
    try {
        for (std::size_t offset = 0; offset < queues_.size(); ++offset) {
            const auto victim = (worker_index + offset) % queues_.size();
            auto& queue = *queues_[victim];
            QueueNode extracted;
            {
                std::lock_guard<std::mutex> lock(queue.mutex);
                if (queue.tasks.empty()) {
                    continue;
                }
                extracted = queue.tasks.extract(queue.tasks.begin());
                if (collect_queue_wait_) {
                    try {
                        queue.waits.push_back(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() -
                                extracted.mapped().enqueued_at));
                    } catch (...) {
                        // Telemetry is best-effort.
                    }
                }
                --pending_;
            }
            entry = std::move(extracted.mapped());
            return true;
        }
        return false;
    } catch (...) {
        fatal_internal_failure("WorkStealingScheduler task extraction");
    }
}

void WorkStealingScheduler::shutdown() {
    try {
        // Closing each queue is the admission barrier for that queue. A submitter
        // either commits before its queue closes or observes closed and rejects.
        for (auto& queue : queues_) {
            std::lock_guard<std::mutex> lock(queue->mutex);
            queue->closed = true;
        }
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            stopping_ = true;
        }
        condition_.notify_all();

        if (current_work_stealing_scheduler == this) {
            return;
        }
        std::lock_guard<std::mutex> join_lock(join_mutex_);
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
    } catch (...) {
        fatal_internal_failure("WorkStealingScheduler shutdown/join");
    }
}

SchedulerStats WorkStealingScheduler::stats() const {
    SchedulerStats result;
    result.submitted = submitted_.load(std::memory_order_relaxed);
    result.completed = completed_.load(std::memory_order_relaxed);
    result.failed = failed_.load(std::memory_order_relaxed);
    result.cancelled = 0; // Work stealing deliberately has no cancellation API.
    return result;
}

std::vector<std::chrono::nanoseconds>
WorkStealingScheduler::queue_wait_samples() const {
    std::vector<std::chrono::nanoseconds> all;
    for (const auto& queue : queues_) {
        std::lock_guard<std::mutex> lock(queue->mutex);
        all.insert(all.end(), queue->waits.begin(), queue->waits.end());
    }
    return all;
}

void WorkStealingScheduler::worker_loop(std::size_t worker_index) noexcept {
    current_work_stealing_scheduler = this;
    try {
        for (;;) {
            Entry entry;
            if (take_task(worker_index, entry)) {
                bool succeeded = true;
                try {
                    entry.task.work();
                } catch (...) {
                    succeeded = false;
                }
                if (succeeded) {
                    ++completed_;
                } else {
                    ++failed_;
                }
                continue;
            }

            std::unique_lock<std::mutex> lock(state_mutex_);
            condition_.wait(lock, [this] {
                return stopping_ || pending_.load(std::memory_order_acquire) > 0;
            });
            if (stopping_ && pending_.load(std::memory_order_acquire) == 0) {
                current_work_stealing_scheduler = nullptr;
                return;
            }
        }
    } catch (...) {
        current_work_stealing_scheduler = nullptr;
        fatal_internal_failure("WorkStealingScheduler worker internal failure");
    }
}

[[noreturn]] void WorkStealingScheduler::fatal_internal_failure(const char* component) noexcept {
    std::fprintf(stderr, "NexusCore fatal internal failure: %s\n", component);
    std::fflush(stderr);
    std::terminate();
}

} // namespace nexuscore
