#pragma once
#include "control/routes.h"
#include "http/relay.h"
#include <thread>

namespace flowgate::control {

// 启动前恢复有效快照。文件写入和主动探测使用独立线程，不占用请求调度名额。
class Maintenance {
  public:
    bool start(RouteTable &routes, const std::vector<http::Upstream> &upstreams,
               std::string cachePath, const std::string &healthPath);

  private:
    std::jthread worker_;
};
} // namespace flowgate::control
