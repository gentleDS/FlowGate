#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace flowgate::quota {

struct Policy {
    uint16_t port = 0;
    int rpm = 60;
    int tpm = 60000;
};

class Budget {
  public:
    // 一次出队任务对应一张票据。Redis 调用只能发生在工作线程。
    explicit Budget(Policy policy, const std::string &application);
    int reserve(const std::string &body);
    void observe(std::string_view bytes, bool streaming);
    void settle();

  private:
    void parseUsage(std::string_view json);
    Policy policy_;
    std::string key_;
    std::string ticket_;
    std::string buffer_;
    bool overflow_ = false;
    bool streaming_ = false;
    std::optional<int> actual_;
};
} // namespace flowgate::quota
