#include "scheduling/dispatcher.h"

#include <algorithm>
#include <cstdio>
#include <stdexcept>
#include <utility>

namespace flowgate {

Dispatcher::Dispatcher(Limits limits) : limits_(limits) {
    if (limits.workers == 0 || limits.waitingPerLane == 0 || limits.batchConcurrency == 0 ||
        limits.batchConcurrency > limits.workers || limits.interactiveWeight == 0) {
        throw std::invalid_argument("invalid dispatcher limits");
    }
    for (std::size_t i = 0; i < limits.workers; ++i) {
        threads_.emplace_back([this](std::stop_token stop) { work(stop); });
    }
}

Dispatcher::~Dispatcher() {
    {
        std::lock_guard lock(mutex_);
        closing_ = true;
    }
    changed_.notify_all();
    // 正常销毁时排空已接受的任务。stop_token 还负责构造中途失败时唤醒已创建的线程。
    for (auto &thread : threads_) {
        thread.join();
    }
}

Dispatcher::Ticket Dispatcher::submit(Lane lane, Job job) {
    // 压测对照使用单一 FIFO 队列；调用方仍持有原始租户身份，配额不变。
    if (limits_.fifoBaseline) {
        lane = Lane::Interactive;
    }
    Ticket ticket;
    {
        std::lock_guard lock(mutex_);
        auto &pending = lane == Lane::Interactive ? interactive_ : batch_;
        if (!job || closing_ || pending.size() >= limits_.waitingPerLane) {
            ++counters_.rejected;
            return rejected;
        }
        ticket = counters_.accepted + 1;
        pending.push_back({ticket, std::move(job)});
        ++counters_.accepted;
    }
    changed_.notify_one();
    return ticket;
}

bool Dispatcher::withdraw(Ticket ticket, Reason reason) {
    // 两队长度都有上限。与 work() 在同一把锁下移除，保证只有一方获得执行权。
    // job 可能捕获大请求体或带析构回调的对象，移出后在锁外释放。
    Job abandoned;
    std::lock_guard lock(mutex_);
    for (auto *queue : {&interactive_, &batch_}) {
        auto it = std::find_if(queue->begin(), queue->end(),
                               [ticket](const Entry &entry) { return entry.ticket == ticket; });
        if (it == queue->end()) {
            continue;
        }
        abandoned = std::move(it->job);
        queue->erase(it);
        if (reason == Reason::Expired) {
            ++counters_.expired;
        } else {
            ++counters_.disconnected;
        }
        return true;
    }
    return false;
}

Dispatcher::Stats Dispatcher::stats() const {
    std::lock_guard lock(mutex_);
    auto snapshot = counters_;
    snapshot.waiting = interactive_.size() + batch_.size();
    return snapshot;
}

bool Dispatcher::ready() const {
    return !interactive_.empty() || (!batch_.empty() && activeBatch_ < limits_.batchConcurrency);
}

Lane Dispatcher::select() {
    const bool batchReady = !batch_.empty() && activeBatch_ < limits_.batchConcurrency;
    // 只在两组都能运行时计权，避免空闲阶段积累额度引起后续突发。
    if (!batchReady) {
        return Lane::Interactive;
    }
    if (!interactive_.empty() && interactiveTurns_ < limits_.interactiveWeight) {
        ++interactiveTurns_;
        return Lane::Interactive;
    }
    interactiveTurns_ = 0;
    return Lane::Batch;
}

void Dispatcher::work(std::stop_token stop) {
    for (;;) {
        std::unique_lock lock(mutex_);
        changed_.wait(lock, stop, [this] { return closing_ || ready(); });
        if (!ready()) {
            return;
        }
        const Lane lane = select();
        auto &pending = lane == Lane::Interactive ? interactive_ : batch_;
        Job job = std::move(pending.front().job);
        pending.pop_front();
        ++counters_.active;
        if (lane == Lane::Batch) {
            ++activeBatch_;
        }
        lock.unlock();

        // 绝不能带着队列锁做网络 I/O，否则慢上游会阻塞所有入队操作。
        try {
            job();
        } catch (...) {
            // 单个任务异常不应终止线程池，网关任务自行向请求方返回错误。
            std::fputs("flowgate: unhandled worker exception\n", stderr);
        }
        lock.lock();
        --counters_.active;
        ++counters_.finished;
        if (lane == Lane::Batch) {
            --activeBatch_;
            changed_.notify_one();
        }
        // 在释放任务捕获的对象之前解锁，析构回调也可以安全读取 stats()。
        lock.unlock();
    }
}

} // namespace flowgate
