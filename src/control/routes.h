#pragma once

#include "control.pb.h"
#include <chrono>
#include <mutex>
#include <optional>
#include <vector>

namespace flowgate::control {

// 下标对应本地预先配置的上游。路由快照从控制面更新，工作线程只能选取现有端点。
class RouteTable {
  public:
    explicit RouteTable(std::size_t count) : count_(count) {}

    bool apply(const rpc::Routes &update) {
        std::lock_guard lock(mutex_);
        if (update.revision() <= revision_ || update.indices().empty() ||
            update.indices_size() > 64) {
            return false;
        }
        for (auto index : update.indices()) {
            if (index >= count_) {
                return false;
            }
        }
        routes_.assign(update.indices().begin(), update.indices().end());
        cursor_ = 0;
        revision_ = update.revision();
        return true;
    }

    std::optional<std::size_t> pick() {
        std::lock_guard lock(mutex_);
        const auto now = Clock::now();
        for (std::size_t i = 0; i < routes_.size(); ++i) {
            const auto index = routes_[cursor_++ % routes_.size()];
            if (now >= cooldown_[index]) {
                return index;
            }
        }
        return std::nullopt;
    }

    void isolate(std::size_t index) {
        std::lock_guard lock(mutex_);
        cooldown_.at(index) = Clock::now() + std::chrono::seconds(5);
    }

  private:
    using Clock = std::chrono::steady_clock;
    const std::size_t count_;
    std::mutex mutex_;
    uint64_t revision_ = 0;
    std::vector<uint32_t> routes_{0};
    std::vector<Clock::time_point> cooldown_ = std::vector<Clock::time_point>(count_);
    std::size_t cursor_ = 0;
};

} // namespace flowgate::control
