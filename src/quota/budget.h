#pragma once
#include "quota/availability.h"
#include "quota/usage.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace flowgate::quota {

// 一个进程使用同一份 Redis 连接配置，密钥不随每次请求拷贝。
struct RedisSettings {
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    std::string password;
    int defaultMaxTokens = 0;
    bool requestStreamUsage = false;
    mutable Availability availability;
    mutable std::atomic<uint64_t> observed{0}, estimated{0}, unconfirmed{0};
};

struct Policy {
    int rpm = 60;
    int tpm = 60000;
    int maxInFlight = 0; // 零保留旧版仅限 RPM/TPM 的语义。
};

struct Scope {
    std::string id;
    Policy policy;
};

class Budget {
  public:
    // 一次出队任务对应一张票据。Redis 调用只能发生在工作线程。
    Budget(const RedisSettings &redis, Policy policy, const std::string &application);
    ~Budget();
    Budget(const Budget &) = delete;
    Budget &operator=(const Budget &) = delete;
    bool prepare(std::string &body);
    const std::string &model() const {
        return model_;
    }
    int reserve(std::chrono::steady_clock::time_point deadline, const Scope *model,
                const Scope *provider);
    const char *deniedScope() const {
        constexpr const char *names[]{"application", "model", "provider"};
        return names[deniedLayer_ - 1];
    }
    bool providerDenied() const {
        return deniedLayer_ == 3;
    }
    bool concurrencyDenied() const {
        return concurrencyDenied_;
    }
    void observe(std::string_view bytes, bool streaming);
    void settle(bool completed);

  private:
    void release(int actual) noexcept;
    const RedisSettings &redis_;
    std::vector<Scope> scopes_;
    std::string model_;
    int estimate_ = 0;
    int deniedLayer_ = 1;
    bool concurrencyDenied_ = false;
    std::string ticket_;
    Usage usage_;
};
} // namespace flowgate::quota
