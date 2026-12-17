#pragma once
#include "http/trace.h"

#include <muduo/net/TcpConnection.h>

#include <atomic>
#include <chrono>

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

// 写入只投递数据，Muduo 连接和 outputBuffer 仅由 I/O 线程访问。
class Downstream : public std::enable_shared_from_this<Downstream> {
  public:
    using Resume = std::function<void(const muduo::net::TcpConnectionPtr &)>;
    Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume, PressureStats &stats,
               AccessLog &log, std::function<void()> wakeRelay);
    Trace trace;
    using Clock = std::chrono::steady_clock;
    enum class Status { Written, Paused, Closed };
    // 首次写入携带响应头，后续仅传块内容。空块表示 chunked 消息结束。
    Status tryWrite(std::string_view head, std::string_view bytes, bool chunked);
    bool write(std::string_view payload) {
        return tryWrite(payload, {}, false) == Status::Written;
    }
    bool canResume() const;
    void endPause(bool timeout, bool resumed);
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
    std::function<void()> wakeRelay_;
    bool probeScheduled_ = false; // 仅由 EventLoop 读写
    bool awaitingDrain_ = false;
    std::weak_ptr<muduo::net::TcpConnection> connection_;
    bool blocked_ = false; // mutex_ 保护，每条响应只有一个生产者
    mutable std::mutex mutex_;

    std::size_t pending_ = 0; // 含尚未被 EventLoop 消费的字节
    bool closed_ = false;
};

} // namespace flowgate::http
