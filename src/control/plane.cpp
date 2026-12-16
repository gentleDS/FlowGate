#include "control/plane.h"

#include <muduo/net/EventLoop.h>

namespace flowgate::control {

Plane::Plane(muduo::net::EventLoop &loop, std::string node, const Dispatcher &dispatcher,
             RouteTable &routes)
    : loop_(loop), node_(std::move(node)), dispatcher_(dispatcher), routes_(routes) {}

bool Plane::start(const std::string &hosts, Endpoints peers) {
    if (hosts.empty()) {
        reconcile(peers);
        return true;
    }
#ifdef FLOWGATE_ZK
    discovery_.emplace(hosts, std::move(peers), [this](Endpoints live) {
        loop_.queueInLoop([this, live = std::move(live)] { reconcile(live); });
    });
    return true;
#else
    return false;
#endif
}

void Plane::reconcile(const Endpoints &peers) {
    loop_.assertInLoopThread();
    // 只增删发生变化的链路。某个节点下线不会重置其他节点的 RPC 序号或路由快照。
    std::erase_if(links_, [&](const auto &entry) {
        return std::find(peers.begin(), peers.end(), entry.first) == peers.end();
    });
    for (const auto &peer : peers) {
        if (!links_.contains(peer)) {
            auto link = std::make_shared<Link>(&loop_, peer, node_, dispatcher_, routes_);
            links_.emplace(peer, link);
            link->start();
        }
    }
}
} // namespace flowgate::control
