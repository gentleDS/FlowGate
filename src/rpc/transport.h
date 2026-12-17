#pragma once

#include <muduo/net/TcpConnection.h>
#include <openssl/ssl.h>

#include <memory>
#include <string>

namespace flowgate::rpc {

using TlsContext = std::shared_ptr<SSL_CTX>;

// 三个文件必须同时提供。只有显式回环部署可以不配置 TLS。
bool loadTls(TlsContext &context, bool required);

// 每条控制连接独占一个 SSL 状态机和一个解密缓冲区，仅限所属 EventLoop 操作。
// 调用端只读写完整的 RPC 字节流，不能绕过 TLS 直接向 socket 发送业务数据。
class Transport {
  public:
    using Connection = muduo::net::TcpConnectionPtr;
    static bool open(const Connection &conn, const TlsContext &context, bool server);
    static Transport *get(const Connection &conn);
    bool ready() const;
    muduo::net::Buffer *receive(const Connection &conn, muduo::net::Buffer *wire);
    bool send(const Connection &conn, const std::string &data);

  private:
    bool handshake(const Connection &conn);
    bool flush(const Connection &conn);
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl_{nullptr, SSL_free};
    muduo::net::Buffer plain_;
};
} // namespace flowgate::rpc
