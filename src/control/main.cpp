#include "control.pb.h"
#include "control/registry.h"
#include "rpc/frame.h"
#include <cstdlib>
#include <optional>

#include <charconv>
#include <iostream>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>

namespace {
using namespace flowgate::rpc;

// 启动参数为监听端口、配置版本及路由序列。重复编号可用于简单加权轮询。
bool number(const char *text, uint64_t &value) {
    std::string_view input(text);
    auto end = input.data() + input.size();
    auto result = std::from_chars(input.data(), end, value);
    return result.ec == std::errc{} && result.ptr == end;
}

void handle(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *input,
            const std::string &snapshot) {
    for (;;) {
        Frame frame;
        const auto result = decode(*input, frame);
        if (result == Result::Incomplete) {
            return;
        }
        Report report;
        if (result == Result::Invalid || frame.header.response() ||
            !report.ParseFromString(frame.payload) || report.node().empty() ||
            report.node().size() > 64 || report.node().find_first_of("\r\n") != std::string::npos) {
            conn->forceClose();
            return;
        }
        std::cout << "node=" << report.node() << " active=" << report.active()
                  << " waiting=" << report.waiting() << std::endl;
        conn->send(encode(frame.header.request_id(), true, snapshot));
    }
}
} // namespace

int main(int argc, char **argv) {
    uint64_t port = 0, revision = 0;
    if (argc < 4 || argc > 67 || !number(argv[1], port) || port == 0 || port > 65535 ||
        !number(argv[2], revision) || !revision) {
        std::cerr << "usage: flow-controller PORT REVISION INDEX [INDEX ...]\n";
        return 2;
    }
    Routes routes;
    routes.set_revision(revision);
    for (int i = 3; i < argc; ++i) {
        uint64_t index = 0;
        if (!number(argv[i], index) || index > 1) {
            std::cerr << "upstream index must be 0 or 1\n";
            return 2;
        }
        routes.add_indices(index);
    }
    muduo::net::EventLoop loop;
    muduo::net::TcpServer server(&loop, muduo::net::InetAddress(port, true), "controller");
    server.setMessageCallback(
        [snapshot = routes.SerializeAsString()](const auto &conn, auto *input, auto) {
            handle(conn, input, snapshot);
        });
    server.start();
#ifdef FLOWGATE_ZK
    std::optional<flowgate::control::Registry> registry;
    if (auto *hosts = std::getenv("FG_ZOOKEEPER"); hosts && *hosts) {
        registry.emplace(hosts, port);
    }
#endif
    loop.loop();
}
