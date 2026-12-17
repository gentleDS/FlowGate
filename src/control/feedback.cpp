#include "control/routes.h"

namespace flowgate::control {
namespace {
using namespace std::chrono_literals;
constexpr auto kValidity = 3s;
} // namespace

bool RouteTable::fresh(Clock::time_point now) const {
    return !group_.empty() && now - feedbackAt_ < kValidity &&
           static_cast<std::size_t>(feedback_.remote_inflight_size()) == states_.size();
}

RouteTable::Stats RouteTable::stats() const {
    std::lock_guard lock(mutex_);
    const auto now = Clock::now();
    Stats result{revision_, conflicts_};
    for (const auto &entry : votes_) {
        const auto &vote = entry.second;
        if (now - vote.sent < kValidity && vote.revision == revision_ && vote.indices == routes_)
            ++result.votes;
    }
    if (fresh(now)) {
        result.peers = feedback_.peers();
        result.active = feedback_.active();
        result.waiting = feedback_.waiting();
    }
    return result;
}

void RouteTable::report(rpc::Report &value) const {
    std::lock_guard lock(mutex_);
    value.set_applied_revision(revision_);
    if (group_.empty())
        return;
    value.set_routing_group(group_);
    for (auto index : routes_)
        value.add_applied_indices(index);
    const auto now = Clock::now();
    for (const auto &state : states_) {
        auto *load = value.add_loads();
        load->set_inflight(state.active);
        if (now - state.measured < 30s) {
            load->set_first_body_ms(state.firstBodyMs);
            load->set_failure_permille(state.failurePermille);
        }
    }
}

void RouteTable::disconnected(const std::string &peer) {
    std::lock_guard lock(mutex_);
    votes_.erase(peer);
}

bool RouteTable::receive(const std::string &peer, const rpc::Routes &update,
                         Clock::time_point sent) {
    std::lock_guard lock(mutex_);
    const auto now = Clock::now();
    auto previous = votes_.find(peer);
    if (now - sent >= kValidity || (previous != votes_.end() && previous->second.sent >= sent))
        return false;
    if (!update.revision() || update.indices_size() < 1 || update.indices_size() > 64 ||
        std::any_of(update.indices().begin(), update.indices().end(),
                    [&](auto i) { return i >= states_.size(); })) {
        votes_.erase(peer);
        return false;
    }
    // 每个配置端点只保留一票。时间用本地发出时刻，迟到回包不能延长旧配置有效期。
    auto &current = votes_[peer];
    current = {sent, update.revision(), {update.indices().begin(), update.indices().end()}};
    if (current.revision < revision_)
        return false;
    bool conflict = current.revision == revision_ && current.indices != routes_;
    unsigned matching = 0;
    for (const auto &entry : votes_) {
        const auto &vote = entry.second;
        if (now - vote.sent >= kValidity || vote.revision != current.revision)
            continue;
        if (vote.indices == current.indices)
            ++matching;
        else
            conflict = true;
    }
    if (conflict)
        ++conflicts_;
    if (current.revision == revision_ && current.indices != routes_)
        return false;
    if (matching < quorum_)
        return false;
    const bool changed = install(update);

    // 动态负载仅作短期提示，不写路由缓存，不参与版本投票。
    const auto &hint = update.feedback();
    if (!group_.empty() && sent > feedbackAt_ && hint.routing_group() == group_ &&
        static_cast<std::size_t>(hint.remote_inflight_size()) == states_.size() &&
        hint.remote_inflight_size() == hint.penalty_permille_size() && hint.peers() < 1024 &&
        std::all_of(hint.remote_inflight().begin(), hint.remote_inflight().end(),
                    [](auto n) { return n <= 1024 * 4096; }) &&
        std::all_of(hint.penalty_permille().begin(), hint.penalty_permille().end(),
                    [](auto n) { return n <= 2000; })) {
        feedback_ = hint;
        feedbackAt_ = sent;
    }
    return changed;
}
} // namespace flowgate::control
