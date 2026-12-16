#pragma once
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace flowgate::quota {

// 一个进程使用同一份 Redis 连接配置，密钥不随每次请求拷贝。
struct RedisSettings {
    std::string host = "127.0.0.1";
    uint16_t port = 0;
    std::string password;
};

struct Policy {
    int rpm = 60;
    int tpm = 60000;
    int maxInFlight = 0; // 零保留旧版仅限 RPM/TPM 的语义。
};

class Budget {
  public:
    // 一次出队任务对应一张票据。Redis 调用只能发生在工作线程。
    Budget(const RedisSettings &redis, Policy policy, const std::string &application);
    ~Budget();
    Budget(const Budget &) = delete;
    Budget &operator=(const Budget &) = delete;
    int reserve(const std::string &body, std::chrono::steady_clock::time_point deadline);
    bool concurrencyDenied() const {
        return concurrencyDenied_;
    }
    void observe(std::string_view bytes, bool streaming);
    void settle(bool completed);

  private:
    void parseUsage(std::string_view json);
    void release(int actual) noexcept;
    const RedisSettings &redis_;
    Policy policy_;
    bool concurrencyDenied_ = false;
    std::string activeKey_;
    std::string key_;
    std::string ticket_;
    std::string buffer_;
    bool overflow_ = false;
    bool streaming_ = false;
    std::optional<int> actual_;
};
} // namespace flowgate::quota
