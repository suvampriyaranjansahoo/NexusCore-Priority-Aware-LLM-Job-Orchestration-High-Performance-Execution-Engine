#include "nexuscore/task_scheduler.hpp"

#include <chrono>
#include <iostream>
#include <thread>

int main() {
    nexuscore::TaskScheduler scheduler(3, 128, std::chrono::seconds(1));

    auto report = scheduler.async(nexuscore::Priority::Normal, [] {
        std::this_thread::sleep_for(std::chrono::milliseconds(40));
        return std::string("report generated");
    });

    auto alarm = scheduler.async(nexuscore::Priority::Critical, [] {
        return std::string("critical alarm processed");
    });

    std::atomic<int> cleanup_count{0};
    const auto cleanup = scheduler.submit_cancellable({
        1001, nexuscore::Priority::Low, "daily-cleanup", [&cleanup_count] {
            ++cleanup_count;
        }});

    scheduler.shutdown();

    std::cout << report.get() << '\n';
    std::cout << alarm.get() << '\n';
    std::cout << "Cleanup ran: " << cleanup_count.load() << '\n';

    const auto stats = scheduler.stats();
    std::cout << "Submitted=" << stats.submitted
              << " completed=" << stats.completed
              << " failed=" << stats.failed
              << " cancelled=" << stats.cancelled << '\n';
    std::cout << "All accepted tasks accounted for: "
              << std::boolalpha
              << (stats.submitted == stats.completed + stats.failed + stats.cancelled)
              << '\n';
    (void)cleanup;
    return 0;
}
