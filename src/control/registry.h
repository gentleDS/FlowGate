#pragma once
#include <cstdint>
#include <functional>
#include <string>
#include <thread>

namespace flowgate::control {

// 非零 publishPort 表示注册本机控制端；零表示订阅。回调来自专用线程，
// 由调用者把通知投递到所属 EventLoop，禁止从 ZooKeeper 线程操作 RPC 对象。
class Registry {
  public:
    using Notify = std::function<void(uint16_t)>;
    Registry(std::string hosts, uint16_t publishPort, Notify notify = {});

  private:
    std::jthread worker_;
};

} // namespace flowgate::control
