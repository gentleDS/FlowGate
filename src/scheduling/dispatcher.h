#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace flowgate {

enum class Lane { Interactive, Batch };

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

    explicit Dispatcher(Limits limits);
    ~Dispatcher();

    Dispatcher(const Dispatcher &) = delete;
    Dispatcher &operator=(const Dispatcher &) = delete;

    // 不等待空位。返回 false 表示该队列已满或正在停机。
    bool submit(Lane lane, Job job);
    struct Stats {
        std::size_t waiting;
        std::size_t active;
    };
    Stats stats() const;

  private:
    bool ready() const;
    Lane select();
    void work(std::stop_token stop);

    const Limits limits_;
    // 队列、计数器、轮次均由同一把锁保护，选队和占用名额不可分割。
    mutable std::mutex mutex_;
    std::size_t active_ = 0;
    std::condition_variable_any changed_;
    std::deque<Job> interactive_;
    std::deque<Job> batch_;
    std::size_t activeBatch_ = 0;
    std::size_t interactiveTurns_ = 0;
    bool closing_ = false;
    // 最后声明，确保销毁线程时互斥量和队列仍然存活。
    std::vector<std::jthread> threads_;
};

} // namespace flowgate
