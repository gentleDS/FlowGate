#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>

namespace flowgate::quota {

// 网关内所有 Redis 准入线程共享一个熔断器。结算绕过熔断，仍尝试归还已有租约。
// 只保护状态转换，Redis 命令在锁外执行。旧请求不能重置新一轮的熔断状态。
class Availability {
    using Clock = std::chrono::steady_clock;

  public:
    struct Stats {
        bool blocked;
        uint64_t failures;
        uint64_t skipped;
    };
    Stats stats() const {
        std::lock_guard guard(mutex_);
        return {probing_ || Clock::now() < retry_, failures_, skipped_};
    }
    std::optional<uint64_t> enter() {
        std::lock_guard guard(mutex_);
        if (probing_ || Clock::now() < retry_) {
            ++skipped_;
            return std::nullopt;
        }
        probing_ = consecutive_ >= 3;
        return generation_;
    }
    void finish(uint64_t generation, bool success) {
        std::lock_guard guard(mutex_);
        if (!success)
            ++failures_;
        if (generation != generation_)
            return;
        probing_ = false;
        if (success) {
            consecutive_ = 0;
            retry_ = {};
        } else if (++consecutive_ >= 3) {
            ++generation_;
            retry_ = Clock::now() + std::chrono::seconds(1u << std::min(4u, consecutive_ - 3));
        }
    }

  private:
    mutable std::mutex mutex_;
    unsigned consecutive_ = 0;
    bool probing_ = false;
    Clock::time_point retry_{};
    uint64_t generation_ = 0, failures_ = 0, skipped_ = 0;
};
} // namespace flowgate::quota
