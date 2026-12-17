#include "scheduling/dispatcher.h"

#include <algorithm>
#include <cstdio>
#include <stdexcept>
#include <unordered_map>
#include <utility>

namespace flowgate {

Dispatcher::Dispatcher(Limits limits, std::vector<AppLimits> applications) : limits_(limits) {
    if (limits.workers == 0 || limits.waitingPerLane == 0 || limits.batchConcurrency == 0 ||
        limits.batchConcurrency > limits.capacity() || limits.interactiveWeight == 0) {
        throw std::invalid_argument("invalid dispatcher limits");
    }
    if (applications.empty()) {
        applications = {{Lane::Interactive, limits.capacity(), limits.waitingPerLane},
                        {Lane::Batch, limits.capacity(), limits.waitingPerLane}};
    }
    for (const auto &app : applications) {
        if (!app.concurrency || app.concurrency > limits.capacity() || !app.waiting ||
            app.waiting > limits.waitingPerLane) {
            throw std::invalid_argument("invalid application limits");
        }
        apps_.push_back({app});
    }
    for (std::size_t i = 0; i < limits.workers; ++i) {
        threads_.emplace_back([this](std::stop_token stop) { work(stop); });
    }
}

std::vector<std::size_t> Dispatcher::reconfigure(const std::vector<AppLimits> &applications) {
    std::unordered_map<std::string, std::size_t> rows;
    for (std::size_t i = 0; i < applications.size(); ++i) {
        const auto &app = applications[i];
        if (app.id.empty() || !rows.emplace(app.id, i).second || !app.concurrency ||
            app.concurrency > limits_.capacity() || !app.waiting ||
            app.waiting > limits_.waitingPerLane) {
            throw std::invalid_argument("invalid application update");
        }
    }
    std::vector<std::size_t> slots(applications.size());
    std::lock_guard lock(mutex_);
    auto next = apps_;
    std::vector<std::size_t> free;
    for (std::size_t i = 0; i < next.size(); ++i) {
        auto &state = next[i];
        auto found = rows.find(state.limits.id);
        if (found == rows.end()) {
            if (!state.active && !state.waiting)
                free.push_back(i);
            continue;
        }
        // 缩减上限只约束后续出队，不强制取消已接收的任务。
        if (state.waiting && state.limits.lane != applications[found->second].lane) {
            throw std::invalid_argument("cannot move a nonempty queue between lanes");
        }
        slots[found->second] = i;
        state.limits = applications[found->second];
        rows.erase(found);
    }
    for (const auto &[id, row] : rows) {
        if (free.empty()) {
            slots[row] = next.size();
            next.push_back({applications[row]});
        } else {
            slots[row] = free.back();
            next[free.back()] = AppState{applications[row]};
            free.pop_back();
        }
    }
    apps_.swap(next);
    changed_.notify_all();
    return slots;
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

Dispatcher::Ticket Dispatcher::submit(std::size_t application, Job job) {
    if (!job) {
        return submitAsync(application, {});
    }
    return submitAsync(application, [job = std::move(job)](Permit) { job(); });
}

Dispatcher::Ticket Dispatcher::submitAsync(std::size_t application, AsyncJob job) {
    Ticket ticket;
    {
        std::lock_guard lock(mutex_);
        if (application >= apps_.size()) {
            ++counters_.rejected;
            return rejected;
        }
        auto &app = apps_[application];
        const auto lane = limits_.fifoBaseline ? Lane::Interactive : app.limits.lane;
        auto &pending = lane == Lane::Interactive ? interactive_ : batch_;
        if (!job || closing_ || app.waiting >= app.limits.waiting ||
            pending.size() >= limits_.waitingPerLane) {
            ++counters_.rejected;
            return rejected;
        }
        ticket = counters_.accepted + 1;
        pending.push_back({ticket, std::move(job), application});
        ++app.waiting;
        ++counters_.accepted;
    }
    changed_.notify_one();
    return ticket;
}

bool Dispatcher::withdraw(Ticket ticket, Reason reason) {
    // 两队长度都有上限。与 work() 在同一把锁下移除，保证只有一方获得执行权。
    // job 可能捕获大请求体或带析构回调的对象，移出后在锁外释放。
    AsyncJob abandoned;
    std::lock_guard lock(mutex_);
    for (auto *queue : {&interactive_, &batch_}) {
        auto it = std::find_if(queue->begin(), queue->end(),
                               [ticket](const Entry &entry) { return entry.ticket == ticket; });
        if (it == queue->end()) {
            continue;
        }
        abandoned = std::move(it->job);
        --apps_[it->application].waiting;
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

Dispatcher::Queue::iterator Dispatcher::candidate(Queue &queue) {
    // 两级调度。应用内保持 FIFO，同组优先服务最久未拿到执行机会的应用。
    // 跳过已达到并发上限的应用，避免队首的长流堵住其他租户。
    // 单应用队列是默认路径，直接检查队首即可。
    if (!queue.empty()) {
        const auto &front = apps_[queue.front().application];
        if (front.waiting == queue.size()) {
            return front.active < front.limits.concurrency ? queue.begin() : queue.end();
        }
    }
    auto best = queue.end();
    for (auto it = queue.begin(); it != queue.end(); ++it) {
        const auto &app = apps_[it->application];
        if (app.active >= app.limits.concurrency) {
            continue;
        }
        if (best == queue.end() || app.lastTurn < apps_[best->application].lastTurn) {
            best = it;
            if (!app.lastTurn || limits_.fifoBaseline) {
                break;
            }
        }
    }
    return best;
}

Dispatcher::Slot::~Slot() {
    std::lock_guard lock(owner_.mutex_);
    --owner_.counters_.active;
    ++owner_.counters_.finished;
    --owner_.apps_[application_].active;
    if (batch_) {
        --owner_.activeBatch_;
    }
    if (owner_.closing_) {
        owner_.changed_.notify_all();
    } else {
        owner_.changed_.notify_one();
    }
}

void Dispatcher::complete(Permit permit, Job job) {
    {
        std::lock_guard lock(mutex_);
        completions_.emplace_back([guard = std::move(permit), job = std::move(job)] { job(); });
    }
    changed_.notify_one();
}

void Dispatcher::work(std::stop_token stop) {
    for (;;) {
        std::unique_lock lock(mutex_);
        Queue::iterator online, batch;
        const bool awake = changed_.wait(lock, stop, [&] {
            if (!completions_.empty() ||
                (closing_ && !counters_.active && interactive_.empty() && batch_.empty())) {
                return true;
            }
            if (counters_.active >= limits_.capacity()) {
                return false;
            }
            online = candidate(interactive_);
            batch = activeBatch_ < limits_.batchConcurrency ? candidate(batch_) : batch_.end();
            return online != interactive_.end() || batch != batch_.end();
        });
        if (!awake || (closing_ && !counters_.active && interactive_.empty() && batch_.empty())) {
            return;
        }
        if (!completions_.empty()) {
            auto finish = std::move(completions_.front());
            completions_.pop_front();
            lock.unlock();
            try {
                finish();
            } catch (...) {
                std::fputs("flowgate: completion failed\n", stderr);
            }
            continue;
        }
        const bool hasOnline = online != interactive_.end();
        const bool hasBatch = batch != batch_.end();
        if (!hasOnline && !hasBatch) {
            return;
        }
        const bool takeBatch =
            hasBatch && (!hasOnline || interactiveTurns_ >= limits_.interactiveWeight);
        if (takeBatch) {
            interactiveTurns_ = 0;
        } else if (hasBatch) {
            ++interactiveTurns_;
        }
        auto &pending = takeBatch ? batch_ : interactive_;
        auto selected = takeBatch ? batch : online;
        auto &app = apps_[selected->application];
        --app.waiting;
        ++app.active;
        app.lastTurn = ++turns_;
        auto permit = std::make_shared<Slot>(*this, selected->application, takeBatch);
        auto job = std::move(selected->job);
        pending.erase(selected);
        ++counters_.active;
        if (takeBatch) {
            ++activeBatch_;
        }
        lock.unlock();

        // 绝不能带着队列锁做网络 I/O，否则慢上游会阻塞所有入队操作。
        try {
            job(std::move(permit));
        } catch (...) {
            // 单个任务异常不应终止线程池，网关任务自行向请求方返回错误。
            std::fputs("flowgate: unhandled worker exception\n", stderr);
        }
    }
}
} // namespace flowgate
