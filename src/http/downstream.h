#pragma once

#include <muduo/net/TcpConnection.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

namespace flowgate::http {

struct PressureStats {
    std::atomic<uint64_t> pauses{0};
    std::atomic<uint64_t> resumes{0};
    std::atomic<uint64_t> timeouts{0};
    std::atomic<uint64_t> blocked{0};
};

// 工作线程只能调用 write/finish/cancelled，Muduo 连接和 outputBuffer 仅由 I/O 线程访问。
class Downstream : public std::enable_shared_from_this<Downstream> {
  public:
    using Resume = std::function<void(const muduo::net::TcpConnectionPtr &)>;
    Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume, PressureStats &stats);
    using Clock = std::chrono::steady_clock;
    bool write(std::string_view payload, Clock::time_point deadline = Clock::time_point::max());
    bool cancelled() const;
    void finish(bool complete, bool reusable = false);

    // 这两个回调在所属 EventLoop 内调用。
    void onProgress();
    void cancel();

  private:
    void flush();
    // 每批只排一个跨线程回调。工作线程写 staging_，I/O 线程交换后独占 sending_。
    std::string staging_;
    std::string sending_;
    Resume resume_;
    PressureStats &stats_;
    bool probeScheduled_ = false; // 仅由 EventLoop 读写
    bool awaitingDrain_ = false;
    std::weak_ptr<muduo::net::TcpConnection> connection_;
    bool blocked_ = false; // mutex_ 保护，每条响应只有一个生产者
    mutable std::mutex mutex_;
    std::condition_variable writable_;
    std::size_t pending_ = 0; // 含尚未被 EventLoop 消费的字节
    bool closed_ = false;
};

} // namespace flowgate::http
