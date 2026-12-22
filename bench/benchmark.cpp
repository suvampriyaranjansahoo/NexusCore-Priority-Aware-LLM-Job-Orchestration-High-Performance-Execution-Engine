#include "nexuscore/task_scheduler.hpp"
#include "nexuscore/work_stealing_scheduler.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <numeric>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;

enum class Workload { Tiny, CpuHeavy, MixedPriority };

const char* workload_name(Workload workload) {
    switch (workload) {
        case Workload::Tiny: return "tiny";
        case Workload::CpuHeavy: return "cpu_heavy";
        case Workload::MixedPriority: return "mixed_priority";
    }
    return "unknown";
}

const char* implementation_name(bool shared) {
    return shared ? "shared_queue" : "work_stealing";
}

nexuscore::Priority task_priority(Workload workload, std::size_t index) {
    if (workload != Workload::MixedPriority) return nexuscore::Priority::Normal;
    const auto slot = index % 20;
    if (slot == 0) return nexuscore::Priority::Critical;
    if (slot < 4) return nexuscore::Priority::High;
    if (slot < 12) return nexuscore::Priority::Normal;
    return nexuscore::Priority::Low;
}

std::uint64_t calculate_result(Workload workload, std::size_t index) {
    std::uint64_t value = static_cast<std::uint64_t>(index + 1);
    int iterations = 0;
    if (workload == Workload::CpuHeavy) {
        iterations = 25000;
    } else if (workload == Workload::MixedPriority) {
        iterations = 300 + static_cast<int>((index * 37U) % 13U) * 1400;
    }

    for (int i = 0; i < iterations; ++i) {
        value = value * 2862933555777941757ULL + 3037000493ULL;
        value ^= value >> 17U;
    }
    return value;
}

std::uint64_t expected_checksum(Workload workload, std::size_t task_count) {
    std::uint64_t checksum = 0;
    for (std::size_t i = 0; i < task_count; ++i) {
        checksum += calculate_result(workload, i);
    }
    return checksum;
}

double percentile_us(std::vector<std::chrono::nanoseconds> samples, double percentile) {
    if (samples.empty()) return std::numeric_limits<double>::quiet_NaN();
    std::sort(samples.begin(), samples.end());
    const auto rank = static_cast<std::size_t>(
        std::ceil(percentile * static_cast<double>(samples.size())));
    const auto index = std::min(samples.size() - 1, rank == 0 ? 0 : rank - 1);
    return std::chrono::duration<double, std::micro>(samples[index]).count();
}

struct RunResult {
    const char* implementation{};
    const char* workload{};
    std::size_t workers{};
    bool telemetry{};
    std::size_t repetition{};
    std::size_t tasks{};
    double elapsed_seconds{};
    double throughput{};
    double p50_us{};
    double p99_us{};
    std::uint64_t checksum{};
};

RunResult run_once(bool shared, Workload workload, std::size_t workers,
                   std::size_t task_count, bool telemetry, std::size_t repetition) {
    std::vector<std::uint64_t> outputs(task_count, 0);
    const auto expected = expected_checksum(workload, task_count);
    if (shared) {
        nexuscore::TaskScheduler scheduler(
            workers, std::numeric_limits<std::size_t>::max(), std::chrono::milliseconds(0),
            telemetry);
        const auto start = Clock::now();
        for (std::size_t i = 0; i < task_count; ++i) {
            const bool accepted = scheduler.submit({
                static_cast<std::uint64_t>(i), task_priority(workload, i),
                workload_name(workload), [&outputs, i, workload] {
                    outputs[i] = calculate_result(workload, i);
                }});
            if (!accepted) throw std::runtime_error("shared-queue task was rejected");
        }
        scheduler.shutdown();
        const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
        const auto checksum = std::accumulate(outputs.begin(), outputs.end(), std::uint64_t{0});
        if (checksum != expected) throw std::runtime_error("shared-queue checksum mismatch");
        const auto waits = scheduler.queue_wait_samples();
        if (telemetry && waits.size() != task_count) {
            throw std::runtime_error("shared-queue telemetry sample count mismatch");
        }
        return {implementation_name(true), workload_name(workload), workers, telemetry,
                repetition, task_count, elapsed, static_cast<double>(task_count) / elapsed,
                percentile_us(waits, 0.50), percentile_us(waits, 0.99), checksum};
    }

    nexuscore::WorkStealingScheduler scheduler(
        workers, std::numeric_limits<std::size_t>::max(), telemetry);
    const auto start = Clock::now();
    for (std::size_t i = 0; i < task_count; ++i) {
        const bool accepted = scheduler.submit({
            static_cast<std::uint64_t>(i), task_priority(workload, i),
            workload_name(workload), [&outputs, i, workload] {
                outputs[i] = calculate_result(workload, i);
            }});
        if (!accepted) throw std::runtime_error("work-stealing task was rejected");
    }
    scheduler.shutdown();
    const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    const auto checksum = std::accumulate(outputs.begin(), outputs.end(), std::uint64_t{0});
    if (checksum != expected) throw std::runtime_error("work-stealing checksum mismatch");
    const auto waits = scheduler.queue_wait_samples();
    if (telemetry && waits.size() != task_count) {
        throw std::runtime_error("work-stealing telemetry sample count mismatch");
    }
    return {implementation_name(false), workload_name(workload), workers, telemetry,
            repetition, task_count, elapsed, static_cast<double>(task_count) / elapsed,
            percentile_us(waits, 0.50), percentile_us(waits, 0.99), checksum};
}

std::size_t parse_positive(const char* text, std::size_t fallback) {
    if (!text) return fallback;
    char* end = nullptr;
    const auto parsed = std::strtoull(text, &end, 10);
    if (end == text || *end != '\0' || parsed == 0) return fallback;
    return static_cast<std::size_t>(parsed);
}

std::string read_first_matching_line(const char* path, const std::string& needle) {
    std::ifstream input(path);
    std::string line;
    while (std::getline(input, line)) {
        if (line.find(needle) != std::string::npos) return line;
    }
    return "not available";
}

void print_environment(std::ostream& out) {
#if defined(__clang__)
    const std::string compiler = std::string("Clang ") + __clang_version__;
#elif defined(__GNUC__)
    const std::string compiler = std::string("GCC ") + __VERSION__;
#elif defined(_MSC_VER)
    const std::string compiler = "MSVC " + std::to_string(_MSC_VER);
#else
    const std::string compiler = "unknown";
#endif
#if defined(__linux__)
    const std::string os = "Linux";
    std::ifstream kernel_file("/proc/sys/kernel/osrelease");
    std::string kernel;
    std::getline(kernel_file, kernel);
    const auto cpu_line = read_first_matching_line("/proc/cpuinfo", "model name");
    const auto affinity = read_first_matching_line("/proc/self/status", "Cpus_allowed_list");
    std::ifstream cpu_limit_file("/sys/fs/cgroup/cpu.max");
    std::string cpu_limit;
    std::getline(cpu_limit_file, cpu_limit);
    out << "# os=" << os << " kernel=" << (kernel.empty() ? "not available" : kernel) << '\n';
    out << "# cpu=" << cpu_line << '\n';
    out << "# affinity=" << affinity << " cgroup_cpu_max="
        << (cpu_limit.empty() ? "not available" : cpu_limit) << '\n';
#elif defined(_WIN32)
    out << "# os=Windows kernel=use system information for exact build\n";
#elif defined(__APPLE__)
    out << "# os=macOS kernel=use uname -r for exact build\n";
#else
    out << "# os=unknown\n";
#endif
    out << "# compiler=" << compiler << '\n';
    out << "# hardware_concurrency=" << std::thread::hardware_concurrency() << '\n';
#ifdef NDEBUG
    out << "# build=Release (NDEBUG)\n";
#else
    out << "# build=non-Release (NDEBUG not defined)\n";
#endif
    out << "# shared queue ageing=disabled for structural comparison\n";
    out << "# throughput timer includes task submission and graceful drain; excludes scheduler construction\n";
    out << "# queue wait is enqueue-to-dequeue time; telemetry-off rows have NaN percentiles\n";
}

} // namespace

int main(int argc, char** argv) {
    const auto requested_repetitions = parse_positive(argc > 1 ? argv[1] : nullptr, 5);
    const auto repetitions = std::max<std::size_t>(5, requested_repetitions);
    const auto task_count = parse_positive(argc > 2 ? argv[2] : nullptr, 5000);
    const std::string output_path = argc > 3 ? argv[3] : "benchmark-results.csv";

    std::ofstream csv(output_path, std::ios::out | std::ios::trunc);
    if (!csv) {
        std::cerr << "Unable to open benchmark CSV output: " << output_path << '\n';
        return 2;
    }

    print_environment(std::cerr);
    std::cerr << "# repetitions=" << repetitions << " tasks_per_workload=" << task_count << '\n';
    csv << "implementation,workload,workers,telemetry,repetition,tasks,elapsed_seconds,"
           "tasks_per_second,p50_queue_wait_us,p99_queue_wait_us,checksum\n";

    const std::vector<Workload> workloads{
        Workload::Tiny, Workload::CpuHeavy, Workload::MixedPriority};
    try {
        for (const auto workload : workloads) {
            const auto workload_tasks = workload == Workload::CpuHeavy
                ? std::max<std::size_t>(500, task_count / 5)
                : (workload == Workload::Tiny ? task_count * 10 : task_count);
            for (const auto workers : {1U, 2U, 4U, 8U}) {
                for (const bool telemetry : {true, false}) {
                    // One warm-up for each implementation and telemetry setting.
                    (void)run_once(true, workload, workers,
                                   std::min<std::size_t>(500, workload_tasks), telemetry, 0);
                    (void)run_once(false, workload, workers,
                                   std::min<std::size_t>(500, workload_tasks), telemetry, 0);

                    for (std::size_t repeat = 1; repeat <= repetitions; ++repeat) {
                        const bool shared_first = (repeat % 2U) == 1U;
                        for (int position = 0; position < 2; ++position) {
                            const bool shared = (position == 0) == shared_first;
                            const auto result = run_once(
                                shared, workload, workers, workload_tasks, telemetry, repeat);
                            csv << result.implementation << ',' << result.workload << ','
                                << result.workers << ',' << (result.telemetry ? "on" : "off")
                                << ',' << result.repetition << ',' << result.tasks << ','
                                << std::fixed << std::setprecision(9) << result.elapsed_seconds
                                << ',' << std::setprecision(2) << result.throughput << ','
                                << result.p50_us << ',' << result.p99_us << ','
                                << result.checksum << '\n';
                        }
                        csv.flush();
                    }
                }
            }
        }
    } catch (const std::exception& error) {
        std::cerr << "Benchmark failed: " << error.what() << '\n';
        return 1;
    }

    std::cerr << "# raw measurements written to " << output_path << '\n';
    return 0;
}
