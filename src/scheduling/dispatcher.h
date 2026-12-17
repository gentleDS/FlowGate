#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace flowgate {

enum class Lane { Interactive, Batch };

struct AppLimits {
    Lane lane;
    std::size_t concurrency;
    std::size_t waiting;
    std::string id{};
};

struct Limits {
    std::size_t workers = 4;
    std::size_t waitingPerLane = 16;
    std::size_t batchConcurrency = 3;
    std::size_t interactiveWeight = 3;
    bool fifoBaseline = false;
    std::size_t maxActive = 0;
    std::size_t capacity() const {
        return maxActive ? maxActive : workers;
    }
};

// 业务线程负责准入和结算。在途名额随异步请求存活，不能在提交到网络循环后提前归还。
class Dispatcher {
  public:
    using Job = std::function<void()>;
    class Slot {
      public:
        Slot(Dispatcher &owner, std::size_t application, bool batch)
            : owner_(owner), application_(application), batch_(batch) {}
        Slot(const Slot &) = delete;
        Slot &operator=(const Slot &) = delete;
        ~Slot();

      private:
        Dispatcher &owner_;
        std::size_t application_;
        bool batch_;
    };
    using Permit = std::shared_ptr<Slot>;
    using AsyncJob = std::function<void(Permit)>;
    using Ticket = std::uint64_t;
    static constexpr Ticket rejected = 0;

    explicit Dispatcher(Limits limits, std::vector<AppLimits> applications = {});
    ~Dispatcher();

    Dispatcher(const Dispatcher &) = delete;
    Dispatcher &operator=(const Dispatcher &) = delete;

    // 不等待空位。只有尚未被工作线程取走的票据才能撤回。
    // 返回新配置行号到稳定槽位的映射。旧任务仍持有原槽位，不能按文件行号归还。
    std::vector<std::size_t> reconfigure(const std::vector<AppLimits> &applications);
    Ticket submitAsync(std::size_t application, AsyncJob job);
    // 每个在途请求至多回投一次，优先于新任务，避免满载时结算无法执行。
    void complete(Permit permit, Job job);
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
        AsyncJob job;
        std::size_t application;
    };
    struct AppState {
        AppLimits limits;
        std::size_t active = 0;
        std::size_t waiting = 0;
        std::uint64_t lastTurn = 0;
    };
    using Queue = std::deque<Entry>;
    std::deque<Job> completions_;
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
