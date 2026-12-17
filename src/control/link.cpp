#include "control/link.h"
#include "rpc/frame.h"

#include <iostream>
#include <muduo/net/EventLoop.h>

namespace flowgate::control {

Link::Link(muduo::net::EventLoop *loop, const Endpoint &peer, std::string node,
           const Dispatcher &dispatcher, RouteTable &routes, rpc::TlsContext tls)
    : loop_(loop), peer_(peer), tls_(std::move(tls)), node_(std::move(node)),
      dispatcher_(dispatcher), routes_(routes) {}

Link::~Link() {
    routes_.disconnected(peer_.name());
    if (client_) {
        client_->stop();
        client_->disconnect();
    }
}

void Link::start() {
    connect();
    schedule();
}

void Link::connect() {
    client_ = std::make_unique<muduo::net::TcpClient>(
        loop_, muduo::net::InetAddress(peer_.ip, peer_.port), "control");
    // 注册中心切换端点后，旧连接的定时器和回包只能看到失效的 weak_ptr。
    client_->setConnectionCallback([weak = weak_from_this()](const auto &conn) {
        if (auto self = weak.lock()) {
            if (conn->connected()) {
                if (rpc::Transport::open(conn, self->tls_, false))
                    self->sync();
            } else {
                self->routes_.disconnected(self->peer_.name());
                self->calls_.disconnect();
                // TCP 连通但证书错误时，立即重连会让两端反复执行昂贵的握手。
                self->loop_->runAfter(self->retrySeconds_, [weak] {
                    if (auto link = weak.lock())
                        link->connect();
                });
                self->retrySeconds_ = std::min(16u, self->retrySeconds_ * 2);
            }
        }
    });
    client_->setMessageCallback([weak = weak_from_this()](const auto &conn, auto *in, auto) {
        if (auto self = weak.lock()) {
            self->receive(conn, in);
        }
    });
    client_->connect();
}

void Link::schedule() {
    loop_->runAfter(1.0, [weak = weak_from_this()] {
        if (auto self = weak.lock()) {
            self->sync();
            self->schedule();
        }
    });
}

void Link::sync() {
    auto conn = client_->connection();
    if (!conn || !conn->connected()) {
        return;
    }
    auto *channel = rpc::Transport::get(conn);
    if (!channel || !channel->ready())
        return;
    const auto status = dispatcher_.stats();
    rpc::Report report;
    report.set_node(node_);
    report.set_active(status.active);
    report.set_waiting(status.waiting);
    routes_.report(report);
    const auto id =
        calls_.add([this, sent = std::chrono::steady_clock::now()](rpc::Pending::Reply reply) {
            if (!reply) {
                std::cerr << "control sync expired or disconnected\n";
                return;
            }
            rpc::Routes routes;
            if (routes.ParseFromString(*reply) && routes_.receive(peer_.name(), routes, sent)) {
                std::cerr << "applied route revision " << routes.revision() << '\n';
            }
        });
    if (!channel->send(conn, rpc::encode(id, false, report.SerializeAsString()))) {
        calls_.finish(id, std::nullopt);
        return;
    }
    // 老连接超时不能误关新连接。迟到响应在 Pending 内按 ID 丢弃。
    loop_->runAfter(2.5, [owner = weak_from_this(), id, weak = std::weak_ptr(conn)] {
        if (auto self = owner.lock(); self && self->calls_.finish(id, std::nullopt)) {
            if (auto timedOut = weak.lock()) {
                timedOut->forceClose();
            }
        }
    });
}

void Link::receive(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *input) {
    auto *channel = rpc::Transport::get(conn);
    if (!channel)
        return;
    const bool ready = channel->ready();
    input = channel->receive(conn, input);
    if (!input)
        return;
    if (!ready && channel->ready())
        sync();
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
        if (calls_.finish(frame.header.request_id(), std::move(frame.payload)))
            retrySeconds_ = 1;
    }
}

} // namespace flowgate::control
