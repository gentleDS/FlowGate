#pragma once

#include <chrono>
#include <functional>
#include <string>
#include <string_view>

namespace flowgate::http {

struct Upstream {
    std::string endpoint;
    std::string bearer;
};

// write 的参数只在回调期间有效。false 表示下游关闭或慢读超时，立即中止下载。
struct Output {
    std::function<bool(std::string_view)> write;
    std::function<bool()> cancelled;
    std::function<void(std::string_view, bool)> observe;
    bool keepAlive = false;
};

struct Result {
    bool complete; // 已发送完整 HTTP 消息（含网关错误）。否则关闭连接，禁止拼接新响应。
    bool upstreamFailed; // 客户端主动取消不应隔离上游。
    bool reusable = false;
    bool receivedResponse = false; // 本地错误不算上游探测成功。
};

Result relay(const Upstream &upstream, const std::string &body, const Output &output,
             std::chrono::milliseconds timeout);

std::string errorResponse(int status, std::string_view reason);

} // namespace flowgate::http
