#include "nexuscore/task_scheduler.hpp"

#include <pybind11/functional.h>
#include <pybind11/pybind11.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace py = pybind11;

namespace {

std::shared_ptr<py::function> make_python_callable(py::function callback) {
    // The callable can be released by a native worker. Its final decref must run
    // with the GIL held; normal completion occurs before interpreter shutdown.
    return std::shared_ptr<py::function>(
        new py::function(std::move(callback)),
        [](py::function* value) {
            if (Py_IsInitialized()) {
                py::gil_scoped_acquire acquire;
                delete value;
            } else {
                // At this point Python objects cannot safely be touched. This is a
                // last-resort shutdown guard, not support for interpreter teardown
                // racing live scheduler workers.
                delete value;
            }
        });
}

class PythonScheduler {
public:
    PythonScheduler(std::size_t workers, std::size_t capacity)
        : scheduler_(workers, capacity) {}

    ~PythonScheduler() { shutdown(); }

    std::uint64_t submit(py::function callback, int priority) {
        if (priority < 1 || priority > 4) {
            throw std::invalid_argument("priority must be between 1 and 4");
        }
        auto callable = make_python_callable(std::move(callback));
        auto id_slot = std::make_shared<std::atomic<std::uint64_t>>(0);
        auto finished = std::make_shared<std::atomic<bool>>(false);
        nexuscore::Task task;
        task.priority = static_cast<nexuscore::Priority>(priority);
        task.name = "python-callback";
        task.work = [this, callable, id_slot, finished]() {
            try {
                {
                    py::gil_scoped_acquire acquire;
                    try {
                        (*callable)();
                    } catch (py::error_already_set& error) {
                        const std::string message = error.what();
                        throw std::runtime_error(message);
                    }
                }
            } catch (...) {
                finished->store(true, std::memory_order_release);
                forget_if_finished(id_slot->load(std::memory_order_acquire));
                throw;
            }
            finished->store(true, std::memory_order_release);
            forget_if_finished(id_slot->load(std::memory_order_acquire));
        };
        auto handle = scheduler_.submit_cancellable(std::move(task));
        if (!handle) {
            throw std::runtime_error("NexusCore queue is full or stopping");
        }
        const auto id = next_id_.fetch_add(1, std::memory_order_relaxed);
        id_slot->store(id, std::memory_order_release);
        {
            std::lock_guard<std::mutex> lock(handles_mutex_);
            if (!finished->load(std::memory_order_acquire)) {
                handles_.emplace(id, *handle);
            }
        }
        return id;
    }

    bool cancel(std::uint64_t id) {
        std::lock_guard<std::mutex> lock(handles_mutex_);
        const auto found = handles_.find(id);
        if (found == handles_.end()) return false;
        const bool cancelled = scheduler_.cancel(found->second);
        if (cancelled) handles_.erase(found);
        return cancelled;
    }

    py::dict stats() const {
        const auto value = scheduler_.stats();
        py::dict result;
        result["submitted"] = value.submitted;
        result["completed"] = value.completed;
        result["failed"] = value.failed;
        result["cancelled"] = value.cancelled;
        return result;
    }

    void shutdown() noexcept {
        if (shutdown_started_.exchange(true)) return;
        // shutdown() joins native workers; release the calling Python thread's GIL
        // so workers can finish callbacks and release Python references.
        try {
            py::gil_scoped_release release;
            scheduler_.shutdown();
        } catch (...) {
            // TaskScheduler shutdown is noexcept in practice and terminates on
            // unrecoverable internal failures. Do not throw from a destructor.
        }
    }

private:
    void forget_if_finished(std::uint64_t id) {
        if (id == 0) return;
        std::lock_guard<std::mutex> lock(handles_mutex_);
        handles_.erase(id);
    }

    nexuscore::TaskScheduler scheduler_;
    std::atomic<std::uint64_t> next_id_{1};
    mutable std::mutex handles_mutex_;
    std::unordered_map<std::uint64_t, nexuscore::TaskHandle> handles_;
    std::atomic<bool> shutdown_started_{false};
};

} // namespace

PYBIND11_MODULE(_nexuscore, module) {
    module.doc() = "Python bindings for the NexusCore C++17 task scheduler";
    py::class_<PythonScheduler>(module, "Scheduler")
        .def(py::init<std::size_t, std::size_t>(), py::arg("workers"), py::arg("capacity") = 1024)
        .def("submit", &PythonScheduler::submit, py::arg("callback"), py::arg("priority") = 2)
        .def("cancel", &PythonScheduler::cancel, py::arg("task_id"))
        .def("stats", &PythonScheduler::stats)
        .def("shutdown", &PythonScheduler::shutdown);
}
