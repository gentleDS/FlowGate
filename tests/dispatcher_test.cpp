#include "scheduling/dispatcher.h"

#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>

using namespace std::chrono_literals;
using flowgate::Dispatcher;
using flowgate::Lane;

namespace {
void require(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void checkOrderAndCapacity() {
    std::promise<void> started, release;
    auto gate = release.get_future().share();
    std::string order;
    {
        Dispatcher dispatcher({1, 4, 1, 3});
        dispatcher.submit(Lane::Interactive, [&] {
            started.set_value();
            gate.wait_for(3s);
        });
        started.get_future().wait();
        for (char c : std::string("1234")) {
            require(dispatcher.submit(Lane::Interactive, [&, c] { order += c; }), "rejected early");
        }
        require(!dispatcher.submit(Lane::Interactive, [] {}), "unbounded queue");
        for (char c : std::string("ab")) {
            require(dispatcher.submit(Lane::Batch, [&, c] { order += c; }), "batch starved");
        }
        release.set_value();
    }
    require(order == "123a4b", "weighted order or shutdown drain broken");
}

void checkBatchIsolation() {
    std::promise<void> release, started, served;
    auto gate = release.get_future().share();
    std::atomic<bool> secondRan = false;
    {
        Dispatcher dispatcher({2, 4, 1, 3});
        dispatcher.submit(Lane::Batch, [&] {
            started.set_value();
            gate.wait_for(5s);
        });
        started.get_future().wait();
        dispatcher.submit(Lane::Batch, [&] { secondRan = true; });
        dispatcher.submit(Lane::Interactive, [&] { served.set_value(); });
        require(served.get_future().wait_for(2s) == std::future_status::ready,
                "interactive request blocked");
        require(!secondRan, "batch concurrency exceeded");
        release.set_value();
    }
    require(secondRan, "queued batch lost");
}
} // namespace

int main() {
    checkOrderAndCapacity();
    checkBatchIsolation();
    std::cout << "dispatcher tests passed\n";
}
