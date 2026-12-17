#include "control/cluster.h"

#include <algorithm>
#include <array>

namespace flowgate::control {
namespace {
using namespace std::chrono_literals;
constexpr std::size_t kMaxNodes = 1024;

bool compatible(const rpc::Report &report, const rpc::Routes &routes) {
    if (report.routing_group().empty() || report.routing_group().size() > 64 ||
        report.loads_size() < 1 || report.loads_size() > 64 || report.active() > 4096 ||
        report.waiting() > 2048 || report.applied_revision() != routes.revision() ||
        !std::equal(routes.indices().begin(), routes.indices().end(),
                    report.applied_indices().begin(), report.applied_indices().end()))
        return false;
    for (auto i : routes.indices())
        if (i >= static_cast<unsigned>(report.loads_size()))
            return false;
    for (const auto &load : report.loads()) {
        if (load.inflight() > 4096 || load.first_body_ms() > 3600000 ||
            load.failure_permille() > 1000)
            return false;
    }
    return true;
}

struct Summary {
    uint32_t remote = 0;
    uint64_t delay = 0;
    uint32_t failures = 0;
    unsigned observed = 0;
};
} // namespace

void Cluster::disconnect(const std::string &connection) {
    auto owner = owners_.find(connection);
    if (owner == owners_.end())
        return;
    nodes_.erase(owner->second);
    owners_.erase(owner);
}

void Cluster::expire() {
    const auto now = Clock::now();
    std::erase_if(nodes_, [&](const auto &entry) {
        if (entry.second.expires > now)
            return false;
        owners_.erase(entry.second.connection);
        return true;
    });
}

void Cluster::reset() {
    owners_.clear();
    nodes_.clear();
}

rpc::Routes Cluster::respond(const std::string &connection, const rpc::Report &report,
                             const rpc::Routes &routes) {
    auto reply = routes;
    if (!compatible(report, routes)) {
        disconnect(connection);
        return reply;
    }
    const auto now = Clock::now();
    const Key key{report.routing_group(), report.node()};
    if (auto owner = owners_.find(connection); owner != owners_.end() && owner->second != key)
        disconnect(connection);
    if (auto prev = nodes_.find(key); prev != nodes_.end()) {
        // 重名节点不能覆盖仍然在线的身份，过期连接的迟到断连不能删除新样本。
        if (prev->second.connection != connection && prev->second.expires > now)
            return reply;
        owners_.erase(prev->second.connection);
    } else if (nodes_.size() >= kMaxNodes)
        return reply;

    // 不保留对端发来的未知 protobuf 字段，限制每个节点的常驻内存。
    auto &sample = nodes_[key];
    sample.connection = connection;
    sample.expires = now + 4s;
    sample.report = report;
    sample.report.DiscardUnknownFields();
    owners_[connection] = key;

    std::array<Summary, 64> summary{};
    auto *result = reply.mutable_feedback();
    result->set_routing_group(key.first);
    for (auto it = nodes_.lower_bound({key.first, ""});
         it != nodes_.end() && it->first.first == key.first; ++it) {
        const auto &peer = it->second;
        const auto &value = peer.report;
        if (peer.expires <= now || value.loads_size() != report.loads_size())
            continue;
        const bool other = peer.connection != connection;
        if (other)
            result->set_peers(result->peers() + 1);
        result->set_active(result->active() + value.active());
        result->set_waiting(result->waiting() + value.waiting());
        for (int i = 0; i < value.loads_size(); ++i) {
            const auto &load = value.loads(i);
            auto &item = summary[i];
            if (other)
                item.remote += load.inflight();
            if (load.first_body_ms() || load.failure_permille()) {
                ++item.observed;
                item.failures += load.failure_permille();
                item.delay += load.first_body_ms();
            }
        }
    }
    // 延迟每秒增加 25% 代价，错误率最多增加 100%。软降权不改变允许的模型与端点。
    for (int i = 0; i < report.loads_size(); ++i) {
        const auto &item = summary[i];
        result->add_remote_inflight(item.remote);
        const auto count = std::max(1u, item.observed);
        const auto delayCost = std::min<uint64_t>(1000, item.delay / count / 4);
        result->add_penalty_permille(delayCost + item.failures / count);
    }
    return reply;
}
} // namespace flowgate::control
