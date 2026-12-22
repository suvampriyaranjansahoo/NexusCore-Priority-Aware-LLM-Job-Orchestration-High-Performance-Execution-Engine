#include "nexuscore/task_scheduler.hpp"

#include <algorithm>
#include <cstdio>
#include <exception>
#include <limits>
#include <utility>

namespace nexuscore {
namespace {
thread_local const TaskScheduler* current_scheduler = nullptr;

int clamp_priority(Priority priority) noexcept {
    const int value = static_cast<int>(priority);
    return std::max(static_cast<int>(Priority::Low),
                    std::min(static_cast<int>(Priority::Critical), value));
}
} // namespace

TaskScheduler::TaskScheduler(
    std::size_t worker_count,
    std::size_t capacity,
    std::chrono::milliseconds aging_interval,
    bool collect_queue_wait)
    : capacity_(capacity),
      aging_interval_(aging_interval),
      collect_queue_wait_(collect_queue_wait),
      identity_(std::make_shared<const std::uint8_t>(std::uint8_t{0})) {
    if (worker_count == 0) {
        throw std::invalid_argument("worker_count must be greater than zero");
    }
    if (aging_interval_.count() < 0) {
        throw std::invalid_argument("aging_interval cannot be negative");
    }

    workers_.reserve(worker_count);
    try {
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back(&TaskScheduler::worker_loop, this);
        }
    } catch (...) {
        // Threads already created are stopped and joined before constructor unwind.
        shutdown();
        throw;
    }
}

TaskScheduler::~TaskScheduler() noexcept {
    if (current_scheduler == this) {
        fatal_internal_failure("TaskScheduler destroyed from one of its own tasks");
    }
    try {
        shutdown();
    } catch (...) {
        fatal_internal_failure("TaskScheduler destructor/shutdown");
    }
}

int TaskScheduler::priority_value(Priority priority) noexcept {
    return clamp_priority(priority);
}

std::size_t TaskScheduler::priority_index(Priority priority) noexcept {
    return static_cast<std::size_t>(priority_value(priority) - 1);
}

Priority TaskScheduler::effective_priority(
    Priority base_priority,
    Clock::duration waited,
    std::chrono::milliseconds aging_interval) noexcept {
    const int base = priority_value(base_priority);
    if (aging_interval.count() <= 0 || waited <= Clock::duration::zero()) {
        return static_cast<Priority>(base);
    }

    const auto interval = std::chrono::duration_cast<Clock::duration>(aging_interval);
    if (interval <= Clock::duration::zero()) {
        return static_cast<Priority>(base);
    }
    const auto promotions = waited / interval;
    const auto bounded = std::min<Clock::duration::rep>(
        promotions, static_cast<Clock::duration::rep>(Priority::Critical));
    return static_cast<Priority>(std::min(
        static_cast<int>(Priority::Critical), base + static_cast<int>(bounded)));
}

bool TaskScheduler::submit(Task task) {
    return submit_cancellable(std::move(task)).has_value();
}

std::optional<TaskHandle> TaskScheduler::submit_cancellable(Task task) {
    if (!task.work) {
        return std::nullopt;
    }

    // If a later index/event allocation fails, this node owns the callable until
    // after mutex_ is released. No user-owned target is destroyed under the lock.
    QueueNode rollback_node;
    std::exception_ptr insertion_error;
    TaskHandle result;
    bool accepted = false;
    Entry staged;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_ || queued_count_ >= capacity_ ||
            next_task_id_ == std::numeric_limits<std::uint64_t>::max() ||
            next_sequence_ == std::numeric_limits<std::uint64_t>::max()) {
            return std::nullopt;
        }

        const std::uint64_t handle_value = next_task_id_;
        const std::uint64_t sequence = next_sequence_;
        const auto enqueued_at = Clock::now();
        const auto priority = static_cast<Priority>(priority_value(task.priority));
        const auto bucket = priority_index(priority);
        staged = Entry{std::move(task), handle_value, sequence, enqueued_at, priority};

        Queue::iterator queue_iterator{};
        AgingIterator aging_iterator{};
        bool queue_inserted = false;
        bool index_inserted = false;
        bool aging_inserted = false;

        try {
            const auto queue_result = queues_[bucket].emplace(sequence, std::move(staged));
            if (!queue_result.second) {
                throw std::logic_error("duplicate task sequence in scheduler queue");
            }
            queue_iterator = queue_result.first;
            queue_inserted = true;
            if (test_submit_failure_stage_ == 1U) {
                test_submit_failure_stage_ = 0;
                throw std::bad_alloc();
            }

            const auto index_result = task_index_.emplace(
                handle_value, TaskIndex{bucket, sequence, AgingIterator{}, false});
            if (!index_result.second) {
                throw std::logic_error("duplicate scheduler task handle");
            }
            index_inserted = true;
            if (test_submit_failure_stage_ == 2U) {
                test_submit_failure_stage_ = 0;
                throw std::bad_alloc();
            }

            if (aging_interval_.count() > 0 && priority != Priority::Critical) {
                aging_iterator = aging_events_.emplace(
                    enqueued_at + aging_interval_,
                    AgingEvent{handle_value, sequence, priority});
                aging_inserted = true;
                auto& index = index_result.first->second;
                index.aging_iterator = aging_iterator;
                index.has_aging_event = true;
                if (test_submit_failure_stage_ == 3U) {
                    test_submit_failure_stage_ = 0;
                    throw std::bad_alloc();
                }
            }

            // Commit point: every data structure is now consistent.
            ++queued_count_;
            ++stats_.submitted;
            ++next_task_id_;
            ++next_sequence_;
            result = TaskHandle(identity_, handle_value);
            accepted = true;
        } catch (...) {
            if (aging_inserted) {
                aging_events_.erase(aging_iterator);
            }
            if (index_inserted) {
                task_index_.erase(handle_value);
            }
            if (queue_inserted) {
                rollback_node = queues_[bucket].extract(queue_iterator);
            }
            insertion_error = std::current_exception();
        }
    }

    if (insertion_error) {
        std::rethrow_exception(insertion_error);
    }
    if (accepted) {
        condition_.notify_one();
        return result;
    }
    return std::nullopt;
}

bool TaskScheduler::cancel(const TaskHandle& handle) {
    const auto owner = handle.owner_.lock();
    if (!owner || owner != identity_ || handle.value_ == 0) {
        return false;
    }

    QueueNode removed_node;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto indexed = task_index_.find(handle.value_);
        if (indexed == task_index_.end()) {
            return false;
        }

        auto& index = indexed->second;
        auto& queue = queues_[index.bucket];
        const auto task = queue.find(index.sequence);
        if (task == queue.end()) {
            // Internal index corruption is not recoverable without risking lost work.
            fatal_internal_failure("TaskScheduler cancellation index invariant");
        }

        removed_node = queue.extract(task);
        if (index.has_aging_event) {
            aging_events_.erase(index.aging_iterator);
        }
        task_index_.erase(indexed);
        --queued_count_;
        ++stats_.cancelled;
    }
    // The node (and its callable) is destroyed after the lock is released.
    return true;
}

void TaskScheduler::promote_due_tasks(Clock::time_point now) {
    if (aging_interval_.count() <= 0) {
        return;
    }

    while (!aging_events_.empty() && aging_events_.begin()->first <= now) {
        auto age_node = aging_events_.extract(aging_events_.begin());
        const auto event_time = age_node.key();
        const AgingEvent event = age_node.mapped();
        const auto indexed = task_index_.find(event.handle_value);
        if (indexed == task_index_.end() || !indexed->second.has_aging_event) {
            continue;
        }

        auto& index = indexed->second;
        auto& old_queue = queues_[index.bucket];
        const auto task_iterator = old_queue.find(event.sequence);
        if (task_iterator == old_queue.end()) {
            fatal_internal_failure("TaskScheduler ageing queue index invariant");
        }

        // Both maps use the same standard allocator. Node-handle transfers avoid
        // allocation while changing effective priority, preserving strong safety.
        auto task_node = old_queue.extract(task_iterator);
        const auto next_priority = static_cast<Priority>(std::min(
            static_cast<int>(Priority::Critical),
            static_cast<int>(event.from_priority) + 1));
        task_node.mapped().effective_priority = next_priority;
        const auto next_bucket = priority_index(next_priority);
        const auto inserted = queues_[next_bucket].insert(std::move(task_node));
        if (!inserted.inserted) {
            fatal_internal_failure("TaskScheduler ageing duplicate sequence invariant");
        }
        index.bucket = next_bucket;

        if (next_priority == Priority::Critical) {
            index.has_aging_event = false;
        } else {
            age_node.key() = event_time + aging_interval_;
            age_node.mapped().from_priority = next_priority;
            index.aging_iterator = aging_events_.insert(std::move(age_node));
            index.has_aging_event = true;
        }
    }
}

void TaskScheduler::shutdown() {
    try {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        condition_.notify_all();

        if (current_scheduler == this) {
            return; // A worker may request stop but must never join itself.
        }

        std::lock_guard<std::mutex> join_lock(join_mutex_);
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
    } catch (...) {
        fatal_internal_failure("TaskScheduler shutdown/join");
    }
}

SchedulerStats TaskScheduler::stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return stats_;
}

std::vector<std::chrono::nanoseconds> TaskScheduler::queue_wait_samples() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_wait_samples_;
}

void TaskScheduler::worker_loop() noexcept {
    current_scheduler = this;
    try {
        for (;;) {
            Entry entry;
            QueueNode extracted;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                condition_.wait(lock, [this] { return stopping_ || queued_count_ > 0; });
                if (stopping_ && queued_count_ == 0) {
                    current_scheduler = nullptr;
                    return;
                }

                const auto now = Clock::now();
                promote_due_tasks(now);

                std::size_t selected_bucket = queues_.size();
                for (std::size_t bucket = queues_.size(); bucket > 0; --bucket) {
                    if (!queues_[bucket - 1].empty()) {
                        selected_bucket = bucket - 1;
                        break;
                    }
                }
                if (selected_bucket == queues_.size()) {
                    fatal_internal_failure("TaskScheduler queued_count/queue invariant");
                }

                auto& selected_queue = queues_[selected_bucket];
                const auto selected = selected_queue.begin();
                extracted = selected_queue.extract(selected);
                const auto handle_value = extracted.mapped().handle_value;
                const auto indexed = task_index_.find(handle_value);
                if (indexed == task_index_.end()) {
                    fatal_internal_failure("TaskScheduler dequeue index invariant");
                }
                if (indexed->second.has_aging_event) {
                    aging_events_.erase(indexed->second.aging_iterator);
                }
                task_index_.erase(indexed);
                --queued_count_;

                if (collect_queue_wait_) {
                    try {
                        queue_wait_samples_.push_back(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                now - extracted.mapped().enqueued_at));
                    } catch (...) {
                        // Telemetry is best-effort and must not fail task execution.
                    }
                }
            }

            // Move payload out and destroy the extracted, moved-from map node unlocked.
            entry = std::move(extracted.mapped());
            bool succeeded = true;
            try {
                entry.task.work();
            } catch (...) {
                succeeded = false;
            }

            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (succeeded) {
                    ++stats_.completed;
                } else {
                    ++stats_.failed;
                }
            }
        }
    } catch (...) {
        current_scheduler = nullptr;
        fatal_internal_failure("TaskScheduler worker internal failure");
    }
}

[[noreturn]] void TaskScheduler::fatal_internal_failure(const char* component) noexcept {
    std::fprintf(stderr, "NexusCore fatal internal failure: %s\n", component);
    std::fflush(stderr);
    std::terminate();
}

} // namespace nexuscore
