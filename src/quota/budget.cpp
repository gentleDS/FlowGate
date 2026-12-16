#include "quota/budget.h"
#include "scripts.h"

#include <cstdio>
#include <hiredis/hiredis.h>
#include <memory>
#include <nlohmann/json.hpp>

namespace flowgate::quota {
namespace {
using Json = nlohmann::json;
using Connection = std::unique_ptr<redisContext, decltype(&redisFree)>;
using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;

redisContext *connection(const RedisSettings &redis) noexcept {
    // 一个进程只连接一个 Redis 端点。每线程独占同步连接，网络失败后下次重建。
    thread_local Connection client(nullptr, redisFree);
    if (!client || client->err) {
        const timeval timeout{0, 250000};
        client.reset(redisConnectWithTimeout(redis.host.c_str(), redis.port, timeout));
        if (!client || client->err || redisSetTimeout(client.get(), timeout) != REDIS_OK) {
            client.reset();
        } else if (!redis.password.empty()) {
            Reply reply(static_cast<redisReply *>(redisCommand(
                            client.get(), "AUTH %b", redis.password.data(), redis.password.size())),
                        freeReplyObject);
            if (!reply || reply->type != REDIS_REPLY_STATUS ||
                std::string_view(reply->str, reply->len) != "OK") {
                client.reset();
            }
        }
    }
    return client.get();
}

constexpr auto kUsageBuffer = 256 * 1024;
} // namespace

Budget::Budget(const RedisSettings &redis, Policy policy, const std::string &application)
    : redis_(redis), policy_(policy),
      activeKey_("flowgate:active:{flowgate:v1:" + application + "}"),
      key_("flowgate:v1:" + application) {}

Budget::~Budget() {
    // 异常退出也走同一条释放路径。若 Redis 不可用，租约到期后自动回收。
    release(-1);
}

int Budget::reserve(const std::string &body, std::chrono::steady_clock::time_point deadline) {
    if (!redis_.port) {
        return 200;
    }
    auto json = Json::parse(body, nullptr, false);
    if (!json.is_object() ||
        json.contains("max_tokens") == json.contains("max_completion_tokens")) {
        return 400;
    }
    const auto &limit =
        json.at(json.contains("max_tokens") ? "max_tokens" : "max_completion_tokens");
    if (!limit.is_number_unsigned() || limit > 1000000 || limit == 0) {
        return 400;
    }
    // 不依赖特定 tokenizer。先按请求字节数加输出上限预留，结束后以 usage 校正。
    // 多候选请求可能产生 n 份输出，不能只按单个候选预留。
    if (json.contains("n") &&
        (!json["n"].is_number_unsigned() || json["n"] == 0 || json["n"] > 1000)) {
        return 400;
    }
    const int estimate = static_cast<int>(body.size()) + limit.get<int>() * json.value("n", 1);
    auto *client = connection(redis_);
    if (!client) {
        return 503;
    }
    // 仅传剩余时长，由 Redis 计算绝对时间，避免网关时钟偏差。
    // 留出慢客户端写等待与 curl 取消回调的余量，不在每个流式回调里同步续租。
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                               deadline - std::chrono::steady_clock::now())
                               .count();
    if (remaining <= 0) {
        return 504;
    }
    const int lifetime = static_cast<int>(remaining) + 4000;
    Reply reply(static_cast<redisReply *>(redisCommand(client, "EVAL %s 2 %s %s %d %d %d %d %d",
                                                       reserveScript, key_.c_str(),
                                                       activeKey_.c_str(), policy_.rpm, policy_.tpm,
                                                       estimate, policy_.maxInFlight, lifetime)),
                freeReplyObject);
    if (!reply || reply->type != REDIS_REPLY_STRING) {
        return 503;
    }
    if (std::string_view(reply->str, reply->len) == "busy") {
        concurrencyDenied_ = true;
        return 429;
    }
    ticket_.assign(reply->str, reply->len);
    return ticket_.empty() ? 429 : 200;
}

void Budget::parseUsage(std::string_view input) {
    auto value = Json::parse(input, nullptr, false);
    if (!value.is_object() || !value.contains("usage") || !value["usage"].is_object()) {
        return;
    }
    const auto &usage = value["usage"];
    if (usage.contains("total_tokens") && usage["total_tokens"].is_number_unsigned() &&
        usage["total_tokens"] <= 1000000000) {
        actual_ = usage["total_tokens"].get<int>();
    }
}

void Budget::observe(std::string_view bytes, bool streaming) {
    if (ticket_.empty() || overflow_) {
        return;
    }
    streaming_ = streaming;
    // SSE 只旁路读取 data 行。支持一行跨多个回调、一个回调含多行。
    // 过大的观测数据只停止用量解析，不中断主响应，也不撤销预留。
    while (!bytes.empty()) {
        auto newline = streaming ? bytes.find('\n') : std::string_view::npos;
        auto part = bytes.substr(0, newline);
        if (buffer_.size() + part.size() > kUsageBuffer) {
            overflow_ = true;
            return;
        }
        buffer_.append(part);
        if (newline == std::string_view::npos) {
            return;
        }
        if (buffer_.starts_with("data:")) {
            parseUsage(std::string_view(buffer_).substr(5));
        }
        buffer_.clear();
        bytes.remove_prefix(newline + 1);
    }
}

void Budget::settle(bool completed) {
    if (ticket_.empty()) {
        return;
    }
    if (completed && !overflow_ && !streaming_) {
        parseUsage(buffer_);
    }
    release(completed && !overflow_ ? actual_.value_or(-1) : -1);
}

void Budget::release(int actual) noexcept {
    if (ticket_.empty()) {
        return;
    }
    auto *client = connection(redis_);
    Reply reply(client ? static_cast<redisReply *>(redisCommand(
                             client, "EVAL %s 2 %s %s %s %d %d", settleScript, key_.c_str(),
                             activeKey_.c_str(), ticket_.c_str(), actual, policy_.maxInFlight))
                       : nullptr,
                freeReplyObject);
    ticket_.clear();
    if (!reply || reply->type != REDIS_REPLY_INTEGER) {
        std::fputs("flowgate: quota release unconfirmed, relying on expiry\n", stderr);
    }
}
} // namespace flowgate::quota
