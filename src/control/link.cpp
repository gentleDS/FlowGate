#include "control/link.h"
#include "rpc/frame.h"

#include <iostream>
#include <muduo/net/EventLoop.h>

namespace flowgate::control {

Link::Link(muduo::net::EventLoop *loop, uint16_t port, std::string node,
           const Dispatcher &dispatcher, RouteTable &routes)
    : loop_(loop), client_(loop, muduo::net::InetAddress(port, true), "control"),
      node_(std::move(node)), dispatcher_(dispatcher), routes_(routes) {}

void Link::start() {
    client_.enableRetry();
    client_.setConnectionCallback([this](const auto &conn) {
        if (conn->connected()) {
            sync();
        } else {
            calls_.disconnect();
        }
    });
    client_.setMessageCallback([this](const auto &conn, auto *in, auto) { receive(conn, in); });
    client_.connect();
    loop_->runEvery(1.0, [this] { sync(); });
}

void Link::sync() {
    auto conn = client_.connection();
    if (!conn || !conn->connected()) {
        return;
    }
    const auto status = dispatcher_.stats();
    rpc::Report report;
    report.set_node(node_);
    report.set_active(status.active);
    report.set_waiting(status.waiting);
    const auto id = calls_.add([this](rpc::Pending::Reply reply) {
        if (!reply) {
            std::cerr << "control sync expired or disconnected\n";
            return;
        }
        rpc::Routes routes;
        if (routes.ParseFromString(*reply) && routes_.apply(routes)) {
            std::cerr << "applied route revision " << routes.revision() << '\n';
        }
    });
    conn->send(rpc::encode(id, false, report.SerializeAsString()));
    // 老连接超时不能误关新连接。迟到响应在 Pending 内按 ID 丢弃。
    loop_->runAfter(2.5, [this, id, weak = std::weak_ptr(conn)] {
        if (calls_.finish(id, std::nullopt)) {
            if (auto timedOut = weak.lock()) {
                timedOut->forceClose();
            }
        }
    });
}

void Link::receive(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *input) {
    for (;;) {
        rpc::Frame frame;
        auto result = rpc::decode(*input, frame);
        if (result == rpc::Result::Incomplete) {
            return;
        }
        if (result == rpc::Result::Invalid || !frame.header.response()) {
            conn->forceClose();
            return;
        }
        calls_.finish(frame.header.request_id(), std::move(frame.payload));
    }
}

} // namespace flowgate::control
