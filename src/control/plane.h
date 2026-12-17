#pragma once

#include "control/link.h"
#include "control/registry.h"

#include <map>
#include <optional>

namespace flowgate::control {

// 每个控制端独立持有连接、待完成调用和重试状态。所有链路共享一张带版本的路由表。
class Plane {
  public:
    Plane(muduo::net::EventLoop &loop, std::string node, const Dispatcher &dispatcher,
          RouteTable &routes);
    bool start(const std::string &hosts, Endpoints peers);

  private:
    void reconcile(const Endpoints &peers);
    muduo::net::EventLoop &loop_;
    const std::string node_;
    const Dispatcher &dispatcher_;
    RouteTable &routes_;
    rpc::TlsContext tls_;
    std::map<Endpoint, std::shared_ptr<Link>> links_;
#ifdef FLOWGATE_ZK
    std::optional<Registry> discovery_;
#endif
};
} // namespace flowgate::control
