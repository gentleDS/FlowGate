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
};

// 在工作线程运行。返回 true 表示已经发出完整的 HTTP 消息，包括网关错误。
// 返回 false 时消息可能已部分发送，调用方必须关闭连接，不能拼接新的响应。
bool relay(const Upstream &upstream, const std::string &body, const Output &output,
           std::chrono::milliseconds timeout);

std::string errorResponse(int status, std::string_view reason);

} // namespace flowgate::http
