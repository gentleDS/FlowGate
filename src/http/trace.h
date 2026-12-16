#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <thread>

namespace flowgate::http {

// 有界队列。日志输出变慢时丢弃记录，禁止 I/O 线程同步等待 stderr。
class AccessLog {
  public:
    explicit AccessLog(bool enabled);
    void append(std::string line);
    uint64_t dropped() const {
        return dropped_.load();
    }
    bool enabled() const {
        return writer_.joinable();
    }

  private:
    std::mutex mutex_;
    std::condition_variable_any changed_;
    std::deque<std::string> pending_;
    std::atomic<uint64_t> dropped_{0};
    std::jthread writer_;
};

class Trace {
  public:
    explicit Trace(AccessLog &log);
    const std::string &id() const {
        return id_;
    }
    void begin() {
        started_ = true;
        start_ = std::chrono::steady_clock::now();
    }
    std::string decorate(std::string_view response);
    void finish(bool complete);

  private:
    AccessLog &log_;
    std::string id_;
    bool started_ = false;
    std::chrono::steady_clock::time_point start_ = std::chrono::steady_clock::now();
    std::atomic<int> status_{0};
    std::atomic_flag finished_ = ATOMIC_FLAG_INIT;
};
} // namespace flowgate::http
