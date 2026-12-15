#pragma once

#include <muduo/net/TcpConnection.h>

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string_view>

namespace flowgate::http {

// 工作线程只能调用 write/finish/cancelled，Muduo 连接和 outputBuffer 仅由 I/O 线程访问。
class Downstream : public std::enable_shared_from_this<Downstream> {
  public:
    explicit Downstream(const muduo::net::TcpConnectionPtr &connection);
    bool write(std::string_view payload);
    bool cancelled() const;
    void finish(bool complete);

    // 这两个回调在所属 EventLoop 内调用。
    void onDrained();
    void cancel();

  private:
    std::weak_ptr<muduo::net::TcpConnection> connection_;
    std::size_t inSocketBuffer_ = 0; // 仅归属 EventLoop 线程
    mutable std::mutex mutex_;
    std::condition_variable writable_;
    std::size_t pending_ = 0; // 含尚未被 EventLoop 消费的字节
    bool closed_ = false;
};

} // namespace flowgate::http
