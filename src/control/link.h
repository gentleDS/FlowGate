#pragma once

#include "control/endpoint.h"
#include "control/routes.h"
#include "rpc/pending.h"
#include "rpc/transport.h"
#include "scheduling/dispatcher.h"
#include <muduo/net/TcpClient.h>

namespace flowgate::control {

// 只在网关主循环上使用。控制端不可达时，工作线程继续读取最后一份有效路由。
class Link : public std::enable_shared_from_this<Link> {
  public:
    Link(muduo::net::EventLoop *loop, const Endpoint &peer, std::string node,
         const Dispatcher &dispatcher, RouteTable &routes, rpc::TlsContext tls);
    void start();
    ~Link();

  private:
    void connect();
    void sync();
    void schedule();
    void receive(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *input);
    muduo::net::EventLoop *loop_;
    const Endpoint peer_;
    rpc::TlsContext tls_;
    std::unique_ptr<muduo::net::TcpClient> client_;
    unsigned retrySeconds_ = 1;
    std::string node_;
    const Dispatcher &dispatcher_;
    RouteTable &routes_;
    rpc::Pending calls_;
};
} // namespace flowgate::control
