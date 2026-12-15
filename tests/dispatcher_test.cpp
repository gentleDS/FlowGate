#include "scheduling/dispatcher.h"

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <future>
#include <iostream>
#include <memory>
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
void checkWithdrawAndOwnership() {
    Dispatcher dispatcher({1, 1, 1, 3});
    std::promise<void> started, release;
    auto gate = release.get_future().share();
    const auto running = dispatcher.submit(Lane::Batch, [&, gate] {
        started.set_value();
        gate.wait_for(3s);
    });
    started.get_future().wait();
    require(!dispatcher.withdraw(running, Dispatcher::Reason::Expired), "removed running job");
    auto body = std::make_shared<std::string>(1024 * 1024, 'x');
    std::weak_ptr<std::string> observer = body;
    auto ticket = dispatcher.submit(Lane::Batch, [body] {});
    body.reset();
    require(!observer.expired(), "queued job lost body");
    require(dispatcher.withdraw(ticket, Dispatcher::Reason::Disconnected), "failed to cancel");
    require(observer.expired(), "cancelled job retained body");
    auto replacement = dispatcher.submit(Lane::Batch, [] {});
    require(replacement && replacement != ticket, "slot or identity reused incorrectly");
    require(!dispatcher.withdraw(ticket, Dispatcher::Reason::Expired),
            "old timer cancelled replacement");
    require(dispatcher.withdraw(replacement, Dispatcher::Reason::Expired), "timeout missed");
    auto stats = dispatcher.stats();
    require(stats.disconnected == 1 && stats.expired == 1 && stats.waiting == 0,
            "cancel/expiry counters disagree");
    release.set_value();
}

void checkApplicationIsolation() {
    std::promise<void> started, release, served;
    auto gate = release.get_future().share();
    std::atomic<bool> overlap = false;
    Dispatcher dispatcher({2, 4, 1, 3}, {{Lane::Interactive, 1, 1}, {Lane::Interactive, 1, 2}});
    dispatcher.submit(0, [&] {
        started.set_value();
        gate.wait_for(4s);
    });
    started.get_future().wait();
    const auto pending = dispatcher.submit(0, [&] { overlap = true; });
    require(pending && !dispatcher.submit(0, [] {}), "application queue not bounded");
    require(dispatcher.submit(1, [&] { served.set_value(); }), "sibling application rejected");
    require(served.get_future().wait_for(2s) == std::future_status::ready && !overlap,
            "sibling blocked or application concurrency breached");
    require(dispatcher.withdraw(pending, Dispatcher::Reason::Disconnected), "withdrawal failed");
    require(dispatcher.submit(0, [] {}), "application slot leaked");
    release.set_value();
}

void checkFairTurns() {
    std::promise<void> started, release;
    auto gate = release.get_future().share();
    std::string order;
    {
        Dispatcher dispatcher({1, 8, 1, 3}, {{Lane::Interactive, 1, 4}, {Lane::Interactive, 1, 4}});
        dispatcher.submit(0, [&] {
            started.set_value();
            gate.wait_for(3s);
        });
        started.get_future().wait();
        for (char c : std::string("123abc")) {
            dispatcher.submit(c < 'a' ? 0 : 1, [&, c] { order += c; });
        }
        release.set_value();
    }
    require(order == "a1b2c3", "same-priority fairness or FIFO order broken");
}

void checkRace() {
    // 让工作线程、超时处理和断连并发竞争。具体胜者不确定，三者之和必须始终为一。
    constexpr int rounds = 1000;
    std::array<std::atomic<int>, rounds> winners{};
    {
        Dispatcher dispatcher({4, rounds, 3, 3});
        std::array<Dispatcher::Ticket, rounds> tickets{};
        std::barrier sync(3);
        auto withdraw = [&](Dispatcher::Reason reason) {
            for (int i = 0; i < rounds; ++i) {
                sync.arrive_and_wait();
                if (dispatcher.withdraw(tickets[i], reason)) {
                    ++winners[i];
                }
            }
        };
        std::jthread timeout(withdraw, Dispatcher::Reason::Expired);
        std::jthread cancel(withdraw, Dispatcher::Reason::Disconnected);
        for (int i = 0; i < rounds; ++i) {
            tickets[i] = dispatcher.submit(Lane::Batch, [&, i] { ++winners[i]; });
            sync.arrive_and_wait();
        }
    }
    for (const auto &winner : winners) {
        require(winner == 1, "job lost or completed twice");
    }
}
} // namespace

int main() {
    checkOrderAndCapacity();
    checkBatchIsolation();
    checkWithdrawAndOwnership();
    checkApplicationIsolation();
    checkFairTurns();
    checkRace();
    std::cout << "dispatcher tests passed\n";
}
