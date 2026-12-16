#pragma once
#include "control/endpoint.h"
#include <functional>
#include <string>
#include <thread>

namespace flowgate::control {

// 注册和订阅分别构造。回调来自专用线程，禁止在该线程操作 Muduo RPC 对象。
class Registry {
  public:
    using Notify = std::function<void(Endpoints)>;
    Registry(std::string hosts, Endpoint local);
    Registry(std::string hosts, Endpoints allowed, Notify notify);

  private:
    std::jthread worker_;
};

} // namespace flowgate::control
