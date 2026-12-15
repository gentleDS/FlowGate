#pragma once

#include <muduo/net/TcpConnection.h>

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

namespace flowgate::http {

// 工作线程只能调用 write/finish/cancelled，Muduo 连接和 outputBuffer 仅由 I/O 线程访问。
class Downstream : public std::enable_shared_from_this<Downstream> {
  public:
    using Resume = std::function<void(const muduo::net::TcpConnectionPtr &)>;
    Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume);
    bool write(std::string_view payload);
    bool cancelled() const;
    void finish(bool complete, bool reusable = false);

    // 这两个回调在所属 EventLoop 内调用。
    void onDrained();
    void cancel();

  private:
    void flush();
    // 每批只排一个跨线程回调。工作线程写 staging_，I/O 线程交换后独占 sending_。
    std::string staging_;
    std::string sending_;
    Resume resume_;
    bool awaitingDrain_ = false;
    std::weak_ptr<muduo::net::TcpConnection> connection_;
    std::size_t inSocketBuffer_ = 0; // 仅归属 EventLoop 线程
    mutable std::mutex mutex_;
    std::condition_variable writable_;
    std::size_t pending_ = 0; // 含尚未被 EventLoop 消费的字节
    bool closed_ = false;
};

} // namespace flowgate::http
