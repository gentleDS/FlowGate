#pragma once

#include "control.pb.h"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace flowgate::control {

// 工作线程共享同一张表。控制端只能指定本地上游编号，无法更换携带密钥的目标地址。
class RouteTable {
    using Clock = std::chrono::steady_clock;
    struct State {
        std::size_t active = 0;
        std::size_t weight = 0;
        unsigned failures = 0;
        bool probing = false;
        unsigned probeFailures = 0;
        Clock::time_point retryAt{};
        uint64_t generation = 0;
    };

  public:
    enum class Outcome { Neutral, Healthy, Failed };

    // 租约的生命周期覆盖一次转发。取消、配额拒绝和异常走中性释放，不污染上游健康度。
    class Lease {
      public:
        Lease(const Lease &) = delete;
        Lease &operator=(const Lease &) = delete;
        Lease(Lease &&other) noexcept
            : owner_(std::exchange(other.owner_, nullptr)), index_(other.index_),
              generation_(other.generation_) {}
        ~Lease() {
            finish(Outcome::Neutral);
        }
        std::size_t index() const {
            return index_;
        }
        void finish(Outcome result, long retryAfter = 0) {
            if (auto *owner = std::exchange(owner_, nullptr)) {
                owner->release(index_, generation_, result, retryAfter);
            }
        }

      private:
        friend class RouteTable;
        Lease(RouteTable *owner, std::size_t index, uint64_t generation)
            : owner_(owner), index_(index), generation_(generation) {}
        RouteTable *owner_;
        std::size_t index_;
        uint64_t generation_;
    };

    explicit RouteTable(std::size_t count, std::vector<uint32_t> initial = {0})
        : routes_(std::move(initial)), states_(count) {
        for (auto index : routes_)
            ++states_.at(index).weight;
    }

    bool apply(const rpc::Routes &update) {
        std::lock_guard lock(mutex_);
        if (update.revision() <= revision_ || update.indices().empty() ||
            update.indices_size() > 64) {
            return false;
        }
        for (auto index : update.indices()) {
            if (index >= states_.size()) {
                return false;
            }
        }
        routes_.assign(update.indices().begin(), update.indices().end());
        for (auto &state : states_) {
            state.weight = 0;
        }
        for (auto index : routes_) {
            ++states_[index].weight;
        }
        cursor_ = 0;
        revision_ = update.revision();
        return true;
    }

    rpc::Routes snapshot() const {
        std::lock_guard lock(mutex_);
        rpc::Routes value;
        value.set_revision(revision_);
        for (auto index : routes_)
            value.add_indices(index);
        return value;
    }

    void health(std::size_t index, bool success) {
        std::lock_guard lock(mutex_);
        auto &state = states_.at(index);
        state.probeFailures = success ? 0 : std::min(state.probeFailures + 1, 2u);
    }

    bool available() const {
        std::lock_guard lock(mutex_);
        for (auto index : routes_) {
            const auto &state = states_[index];
            if (state.probeFailures < 2 && !state.probing && state.retryAt <= Clock::now())
                return true;
        }
        return false;
    }

    uint64_t revision() const {
        std::lock_guard lock(mutex_);
        return revision_;
    }

    std::optional<Lease> acquire(Clock::time_point now = Clock::now(),
                                 uint64_t allowed = UINT64_MAX) {
        std::lock_guard lock(mutex_);
        std::optional<std::size_t> selected;
        for (std::size_t i = 0; i < routes_.size(); ++i) {
            const auto pos = (cursor_ + i) % routes_.size();
            if (!(allowed & (uint64_t{1} << routes_[pos])))
                continue;
            const auto &candidate = states_[routes_[pos]];
            if (candidate.probeFailures >= 2 || candidate.probing || now < candidate.retryAt) {
                continue;
            }
            if (!selected) {
                selected = pos;
                continue;
            }
            // 按在途数 / 权重比较，平局沿快照顺序轮转，避免长 SSE 持续堆积在同一端点。
            const auto &best = states_[routes_[*selected]];
            if (candidate.active * best.weight < best.active * candidate.weight) {
                selected = pos;
            }
        }
        if (!selected) {
            return std::nullopt;
        }
        cursor_ = (*selected + 1) % routes_.size();
        const auto index = routes_[*selected];
        auto &state = states_[index];
        ++state.active;
        state.probing = state.failures != 0;
        return Lease(this, index, state.generation);
    }

  private:
    void release(std::size_t index, uint64_t generation, Outcome outcome, long retryAfter) {
        std::lock_guard lock(mutex_);
        auto &state = states_[index];
        --state.active;
        // 熔断前已发出的旧请求只能归还名额，不能覆盖新一轮探测结果。
        if (state.generation != generation) {
            return;
        }
        state.probing = false;
        if (retryAfter > 0) {
            ++state.generation;
            state.failures = 1;
            state.retryAt = Clock::now() + std::chrono::seconds(retryAfter);
        } else if (outcome == Outcome::Failed) {
            ++state.generation;
            state.failures = std::min(5u, state.failures + 1);
            state.retryAt =
                Clock::now() + std::chrono::seconds(std::min(60u, 5u << (state.failures - 1)));
        } else if (outcome == Outcome::Healthy && state.failures) {
            state.failures = 0;
            state.retryAt = {};
        }
    }

    mutable std::mutex mutex_;
    uint64_t revision_ = 0;
    std::vector<uint32_t> routes_{0};
    std::vector<State> states_;
    std::size_t cursor_ = 0;
};
} // namespace flowgate::control
