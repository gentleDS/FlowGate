#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace flowgate {

enum class Lane { Interactive, Batch };

struct AppLimits {
    Lane lane;
    std::size_t concurrency;
    std::size_t waiting;
};

struct Limits {
    std::size_t workers = 4;
    std::size_t waitingPerLane = 16;
    std::size_t batchConcurrency = 3;
    std::size_t interactiveWeight = 3;
    bool fifoBaseline = false;
};

// 两组队列共用固定工作线程。每个 Job 只在一个工作线程执行，
// 返回即释放本次并发名额。调用方负责处理自己的业务异常。
class Dispatcher {
  public:
    using Job = std::function<void()>;
    using Ticket = std::uint64_t;
    static constexpr Ticket rejected = 0;

    explicit Dispatcher(Limits limits, std::vector<AppLimits> applications = {});
    ~Dispatcher();

    Dispatcher(const Dispatcher &) = delete;
    Dispatcher &operator=(const Dispatcher &) = delete;

    // 不等待空位。只有尚未被工作线程取走的票据才能撤回。
    Ticket submit(std::size_t application, Job job);
    // 用于默认的在线、批量双应用配置。
    Ticket submit(Lane lane, Job job) {
        return submit(lane == Lane::Interactive ? 0u : 1u, std::move(job));
    }
    enum class Reason { Disconnected, Expired };
    bool withdraw(Ticket ticket, Reason reason);
    struct Stats {
        std::size_t waiting;
        std::size_t active;
        std::uint64_t accepted;
        std::uint64_t rejected;
        std::uint64_t expired;
        std::uint64_t disconnected;
        std::uint64_t finished;
    };
    Stats stats() const;

  private:
    void work(std::stop_token stop);

    const Limits limits_;
    // 队列、计数器、轮次均由同一把锁保护，选队和占用名额不可分割。
    mutable std::mutex mutex_;
    Stats counters_{};
    std::condition_variable_any changed_;
    struct Entry {
        Ticket ticket;
        Job job;
        std::size_t application;
    };
    struct AppState {
        AppLimits limits;
        std::size_t active = 0;
        std::size_t waiting = 0;
        std::uint64_t lastTurn = 0;
    };
    using Queue = std::deque<Entry>;
    Queue::iterator candidate(Queue &queue);
    std::vector<AppState> apps_;
    std::uint64_t turns_ = 0;
    std::deque<Entry> interactive_;
    std::deque<Entry> batch_;
    std::size_t activeBatch_ = 0;
    std::size_t interactiveTurns_ = 0;
    bool closing_ = false;
    // 最后声明，确保销毁线程时互斥量和队列仍然存活。
    std::vector<std::jthread> threads_;
};

} // namespace flowgate
