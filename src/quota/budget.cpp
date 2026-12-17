#include "quota/budget.h"
#include "scripts.h"

#include <cstdio>
#include <hiredis/hiredis.h>
#include <memory>
#include <nlohmann/json.hpp>
#include <unordered_set>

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

// 所有 key 由配置生成。命令参数逐项传递，禁止把模型名拼入 Lua 源码。
Reply evaluate(const RedisSettings &redis, const std::vector<Scope> &scopes, const char *script,
               std::vector<std::string> args) {
    auto *client = connection(redis);
    if (!client)
        return Reply(nullptr, freeReplyObject);
    std::vector<std::string> keys;
    for (const auto &scope : scopes) {
        const auto key = "flowgate:v1:" + scope.id;
        keys.push_back(key);
        keys.push_back("flowgate:active:{" + key + "}");
    }
    const auto count = std::to_string(keys.size());
    std::vector<const char *> argv{"EVAL", script, count.c_str()};
    for (const auto &key : keys)
        argv.push_back(key.c_str());
    for (const auto &arg : args)
        argv.push_back(arg.c_str());
    return Reply(static_cast<redisReply *>(
                     redisCommandArgv(client, static_cast<int>(argv.size()), argv.data(), nullptr)),
                 freeReplyObject);
}

constexpr auto kUsageBuffer = 256 * 1024;
} // namespace

Budget::Budget(const RedisSettings &redis, Policy policy, const std::string &application)
    : redis_(redis), scopes_{{application, policy}} {}

Budget::~Budget() {
    // 异常退出也走同一条释放路径。若 Redis 不可用，租约到期后自动回收。
    release(-1);
}

bool Budget::prepare(const std::string &body) {
    if (!redis_.port)
        return true;
    std::unordered_set<std::string> fields;
    bool duplicate = false;
    auto json = Json::parse(
        body,
        [&](int depth, Json::parse_event_t event, Json &value) {
            if (depth == 1 && event == Json::parse_event_t::key &&
                !fields.insert(value.get<std::string>()).second)
                duplicate = true;
            return true;
        },
        false);
    if (json.contains("model") && json["model"].is_string())
        model_ = json["model"].get<std::string>();
    if (duplicate || !json.is_object() ||
        json.contains("max_tokens") == json.contains("max_completion_tokens")) {
        return false;
    }
    const auto &limit =
        json.at(json.contains("max_tokens") ? "max_tokens" : "max_completion_tokens");
    if (!limit.is_number_unsigned() || limit > 1000000 || limit == 0) {
        return false;
    }
    // 不依赖特定 tokenizer。先按请求字节数加输出上限预留，结束后以 usage 校正。
    // 多候选请求可能产生 n 份输出，不能只按单个候选预留。
    if (json.contains("n") &&
        (!json["n"].is_number_unsigned() || json["n"] == 0 || json["n"] > 1000)) {
        return false;
    }
    estimate_ = static_cast<int>(body.size()) + limit.get<int>() * json.value("n", 1);
    return true;
}

int Budget::reserve(std::chrono::steady_clock::time_point deadline, const Scope *model,
                    const Scope *provider) {
    if (!redis_.port)
        return 200;
    // 只有上一轮明确的供应商拒绝允许重选。超时或无回包时扣账结果未知。
    if (scopes_.size() > 1) {
        if (!ticket_.empty() || !providerDenied() || !model || !provider)
            return 503;
        scopes_.resize(1);
        deniedLayer_ = 1;
        concurrencyDenied_ = false;
    }
    if (!ticket_.empty())
        return 503;
    if (model && provider) {
        scopes_.push_back(*model);
        scopes_.push_back(*provider);
    }
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
                               deadline - std::chrono::steady_clock::now())
                               .count();
    if (remaining <= 0)
        return 504;
    std::vector<std::string> args{std::to_string(estimate_), std::to_string(remaining + 4000)};
    for (const auto &scope : scopes_) {
        args.push_back(std::to_string(scope.policy.rpm));
        args.push_back(std::to_string(scope.policy.tpm));
        args.push_back(std::to_string(scope.policy.maxInFlight));
    }
    auto reply = evaluate(redis_, scopes_, reserveScript, std::move(args));
    if (!reply)
        return 503;
    if (reply->type == REDIS_REPLY_INTEGER) {
        const auto reason = reply->integer;
        if (!reason || reason < -3 || reason > 3 ||
            static_cast<std::size_t>(std::abs(reason)) > scopes_.size())
            return 503;
        concurrencyDenied_ = reason > 0;
        deniedLayer_ = static_cast<int>(std::abs(reason));
        return 429;
    }
    if (reply->type != REDIS_REPLY_STRING)
        return 503;
    ticket_.assign(reply->str, reply->len);
    return ticket_.empty() ? 503 : 200;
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
    Reply reply(nullptr, freeReplyObject);
    try {
        reply = evaluate(redis_, scopes_, settleScript, {ticket_, std::to_string(actual)});
    } catch (...) {
        // 析构路径不能抛出，保留预扣和租约直至过期。
    }
    ticket_.clear();
    if (!reply || reply->type != REDIS_REPLY_INTEGER) {
        std::fputs("flowgate: quota release unconfirmed, relying on expiry\n", stderr);
    }
}
} // namespace flowgate::quota
