#include "quota/budget.h"
#include "scripts.h"

#include <hiredis/hiredis.h>
#include <iostream>
#include <memory>
#include <nlohmann/json.hpp>

namespace flowgate::quota {
namespace {
using Json = nlohmann::json;
using Connection = std::unique_ptr<redisContext, decltype(&redisFree)>;
using Reply = std::unique_ptr<redisReply, decltype(&freeReplyObject)>;

redisContext *connection(uint16_t port) {
    // 一个进程只连接本机一个 Redis 端口。每线程独占同步连接，网络失败后下次重建。
    thread_local Connection client(nullptr, redisFree);
    if (!client || client->err) {
        const timeval timeout{0, 250000};
        client.reset(redisConnectWithTimeout("127.0.0.1", port, timeout));
        if (!client || client->err || redisSetTimeout(client.get(), timeout) != REDIS_OK) {
            client.reset();
        }
    }
    return client.get();
}

constexpr auto kUsageBuffer = 256 * 1024;
} // namespace

Budget::Budget(Policy policy, const std::string &application)
    : policy_(policy), key_("flowgate:v1:" + application) {}

int Budget::reserve(const std::string &body) {
    if (!policy_.port) {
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
    auto *client = connection(policy_.port);
    if (!client) {
        return 503;
    }
    Reply reply(
        static_cast<redisReply *>(redisCommand(client, "EVAL %s 1 %s %d %d %d", reserveScript,
                                               key_.c_str(), policy_.rpm, policy_.tpm, estimate)),
        freeReplyObject);
    if (!reply || reply->type != REDIS_REPLY_STRING) {
        return 503;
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

void Budget::settle() {
    if (ticket_.empty() || overflow_) {
        return;
    }
    if (!streaming_) {
        parseUsage(buffer_);
    }
    if (!actual_) {
        return;
    }
    auto *client = connection(policy_.port);
    Reply reply(
        client ? static_cast<redisReply *>(redisCommand(client, "EVAL %s 1 %s %s %d", settleScript,
                                                        key_.c_str(), ticket_.c_str(), *actual_))
               : nullptr,
        freeReplyObject);
    if (!reply || reply->type != REDIS_REPLY_INTEGER) {
        std::cerr << "usage settlement unavailable, keeping reservation\n";
    }
}

} // namespace flowgate::quota
