#include "control.pb.h"
#include "control/cluster.h"
#include "control/registry.h"
#include "rpc/frame.h"
#include "rpc/transport.h"
#include <cstdlib>
#include <optional>

#include <atomic>
#include <charconv>
#include <csignal>
#include <fstream>
#include <iostream>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpServer.h>
#include <sstream>
#include <unordered_set>

namespace {
using namespace flowgate::rpc;

// 启动参数为监听端口、配置版本及路由序列。重复编号可用于简单加权轮询。
bool number(std::string_view input, uint64_t &value) {
    auto end = input.data() + input.size();
    auto result = std::from_chars(input.data(), end, value);
    return result.ec == std::errc{} && result.ptr == end;
}

std::atomic_flag reloadRequested = ATOMIC_FLAG_INIT;

void requestReload(int) {
    reloadRequested.test_and_set(std::memory_order_relaxed);
}

// 只在控制端主循环执行。先完整解析新配置，非法、空白或旧版本均保留原快照。
bool reload(const std::string &path, Routes &current) {
    std::ifstream file(path, std::ios::binary);
    char data[1025];
    file.read(data, sizeof(data));
    if (file.bad() || !file.eof() || file.gcount() == 0) {
        return false;
    }
    std::istringstream input(std::string(data, file.gcount()));
    Routes next;
    std::string token;
    uint64_t value = 0;
    if (!(input >> token) || !number(token, value) || value <= current.revision()) {
        return false;
    }
    next.set_revision(value);
    while (input >> token) {
        if (next.indices_size() >= 64 || !number(token, value) || value > 63) {
            return false;
        }
        next.add_indices(value);
    }
    if (next.indices().empty()) {
        return false;
    }
    current.Swap(&next);
    return true;
}

void handle(const muduo::net::TcpConnectionPtr &conn, muduo::net::Buffer *input,
            const Routes &routes, flowgate::control::Cluster &cluster) {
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
                  << " waiting=" << report.waiting()
                  << " applied_revision=" << report.applied_revision() << std::endl;
        const auto snapshot = cluster.respond(conn->name(), report, routes).SerializeAsString();
        if (!Transport::get(conn)->send(conn, encode(frame.header.request_id(), true, snapshot)))
            return;
    }
}
} // namespace

int main(int argc, char **argv) {
    uint64_t port = 0, revision = 0;
    const bool fromFile = argc == 4 && std::string_view(argv[2]) == "--routes";
    if (argc < 4 || argc > 67 || !number(argv[1], port) || port == 0 || port > 65535 ||
        (!fromFile && (!number(argv[2], revision) || !revision))) {
        std::cerr << "usage: flow-controller PORT {REVISION INDEX [INDEX ...] | --routes FILE}\n";
        return 2;
    }
    Routes routes;
    if (fromFile) {
        std::signal(SIGHUP, requestReload);
        if (!reload(argv[3], routes)) {
            std::cerr << "invalid initial routes\n";
            return 2;
        }
    } else {
        routes.set_revision(revision);
        for (int i = 3; i < argc; ++i) {
            uint64_t index = 0;
            if (!number(argv[i], index) || index > 63) {
                std::cerr << "upstream index must be 0 through 63\n";
                return 2;
            }
            routes.add_indices(index);
        }
    }
    using namespace flowgate::control;
    Endpoint local{"127.0.0.1", static_cast<uint16_t>(port)};
    if (const char *bind = std::getenv("FG_CONTROL_BIND")) {
        local.ip = bind;
    }
    std::unordered_set<std::string> gateways;
    if (const char *raw = std::getenv("FG_GATEWAY_IPS")) {
        std::istringstream input(raw);
        std::string ip;
        while (std::getline(input, ip, ',')) {
            if (!validAddress(ip) || !gateways.insert(ip).second) {
                std::cerr << "invalid FG_GATEWAY_IPS\n";
                return 2;
            }
        }
        if (gateways.empty() || std::string_view(raw).ends_with(',')) {
            return 2;
        }
    }
    if (!validAddress(local.ip) || (local.ip != "127.0.0.1" && gateways.empty())) {
        std::cerr << "invalid FG_CONTROL_BIND or missing FG_GATEWAY_IPS\n";
        return 2;
    }
    TlsContext tls;
    if (!loadTls(tls, local.ip != "127.0.0.1")) {
        std::cerr << "missing or invalid RPC TLS files\n";
        return 2;
    }
    muduo::net::EventLoop loop;
    Cluster cluster;
    loop.runEvery(1.0, [&cluster] { cluster.expire(); });
    if (fromFile) {
        loop.runEvery(0.25, [&, path = std::string(argv[3])] {
            if (!reloadRequested.test(std::memory_order_relaxed)) {
                return;
            }
            reloadRequested.clear(std::memory_order_relaxed);
            if (reload(path, routes)) {
                cluster.reset();
                std::cerr << "serving revision " << routes.revision() << std::endl;
            } else {
                std::cerr << "ignored route update, keeping revision " << routes.revision()
                          << std::endl;
            }
        });
    }
    muduo::net::TcpServer server(&loop, muduo::net::InetAddress(local.ip, local.port),
                                 "controller");
    server.setConnectionCallback([&gateways, &tls, &cluster](const auto &conn) {
        if (!conn->connected()) {
            cluster.disconnect(conn->name());
            return;
        }
        if (!gateways.empty() && !gateways.contains(conn->peerAddress().toIp())) {
            conn->forceClose();
            return;
        }
        // forceClose 异步执行。只有通过来源检查的连接才能进入解帧逻辑。
        Transport::open(conn, tls, true);
    });
    server.setMessageCallback([&routes, &cluster](const auto &conn, auto *input, auto) {
        if (auto *channel = Transport::get(conn)) {
            if (auto *plain = channel->receive(conn, input))
                handle(conn, plain, routes, cluster);
        }
    });
    const auto *hosts = std::getenv("FG_ZOOKEEPER");
#ifndef FLOWGATE_ZK
    if (hosts && *hosts) {
        std::cerr << "rebuild with FLOWGATE_ZK enabled\n";
        return 2;
    }
#endif
    server.start();
#ifdef FLOWGATE_ZK
    std::optional<Registry> registry;
    if (hosts && *hosts) {
        registry.emplace(hosts, local);
    }
#endif
    loop.loop();
}
