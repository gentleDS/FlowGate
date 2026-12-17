#pragma once
#include "control.pb.h"
#include <chrono>
#include <map>
#include <string>

namespace flowgate::control {

// 只在控制端 EventLoop 中访问。一个已认证的 TCP 连接最多占用一个样本。
class Cluster {
  public:
    rpc::Routes respond(const std::string &connection, const rpc::Report &report,
                        const rpc::Routes &routes);
    void disconnect(const std::string &connection);
    void expire();
    void reset();

  private:
    using Clock = std::chrono::steady_clock;
    struct Sample {
        std::string connection;
        Clock::time_point expires;
        rpc::Report report;
    };
    using Key = std::pair<std::string, std::string>;
    std::map<Key, Sample> nodes_;
    std::map<std::string, Key> owners_;
};
} // namespace flowgate::control
