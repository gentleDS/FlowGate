#pragma once

#include "http/downstream.h"
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace flowgate::http {

struct Upstream {
    std::string endpoint;
    std::string bearer;
};

struct Timeouts {
    long connectMs = 2000;
    long firstMs = 0;
    long idleMs = 0;
};

struct Result {
    bool complete; // 已发送完整 HTTP 消息（含网关错误）。否则关闭连接，禁止拼接新响应。
    bool upstreamFailed; // 客户端主动取消不应隔离上游。
    bool reusable = false;
    bool receivedResponse = false; // 本地错误不算上游探测成功。
    long retryAfter = 0;
    uint32_t firstBodyMs = 0;
    bool limited = false;
};

struct Transfer {
    const Upstream &upstream;
    std::string body;
    std::shared_ptr<Downstream> output;
    bool keepAlive;
    std::chrono::steady_clock::time_point deadline;
    std::function<void(std::string_view, bool)> observe;
    std::function<void(Result)> done;
};

// 独立网络循环独占所有 easy handle 和连接缓存。submit 只投递任务并唤醒循环。
class Relay {
  public:
    Relay(Timeouts timeouts, std::size_t capacity);
    ~Relay();
    void submit(Transfer request);
    void wake();

  private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

std::string errorResponse(int status, std::string_view reason);

} // namespace flowgate::http
