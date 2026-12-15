// Adapted from Krpc/src/zookeeperutil.cc, GPL-3.0. See ../rpc/COPYING.
// FlowGate 2026-12-15: bounded refresh, session renewal, no global connection state.
#include "control/registry.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <zookeeper/zookeeper.h>

namespace flowgate::control {
namespace {
using namespace std::chrono_literals;
constexpr char kRoot[] = "/flowgate-local-control";
using Handle = std::unique_ptr<zhandle_t, decltype(&zookeeper_close)>;

void onSession(zhandle_t *, int, int, const char *, void *) {
    // 回调线程不做同步 I/O，专用线程通过 zoo_state 检查会话。
}

bool createNode(zhandle_t *zk, const std::string &path, int flags) {
    const int code =
        zoo_create(zk, path.c_str(), nullptr, 0, &ZOO_OPEN_ACL_UNSAFE, flags, nullptr, 0);
    return code == ZOK || code == ZNODEEXISTS;
}

std::optional<uint16_t> discover(zhandle_t *zk) {
    String_vector nodes{};
    if (zoo_get_children(zk, kRoot, 0, &nodes) != ZOK) {
        return std::nullopt;
    }
    // 只允许回环网络的数字端口，稳定选择最小端口；目录为空表示暂无控制端。
    uint16_t port = 0;
    for (int i = 0; i < nodes.count; ++i) {
        const std::string_view name(nodes.data[i]);
        uint16_t next = 0;
        const auto end = name.data() + name.size();
        const auto parsed = std::from_chars(name.data(), end, next);
        if (parsed.ec == std::errc{} && parsed.ptr == end && next && (!port || next < port)) {
            port = next;
        }
    }
    deallocate_String_vector(&nodes);
    return port;
}

void refresh(std::stop_token stop, std::string hosts, uint16_t port, Registry::Notify notify) {
    Handle zk(nullptr, zookeeper_close);
    uint16_t current = 0;
    while (!stop.stop_requested()) {
        if (!zk || is_unrecoverable(zk.get())) {
            zk.reset(zookeeper_init(hosts.c_str(), onSession, 5000, nullptr, nullptr, 0));
        }
        if (zk && zoo_state(zk.get()) == ZOO_CONNECTED_STATE) {
            if (zoo_exists(zk.get(), kRoot, 0, nullptr) == ZNONODE) {
                createNode(zk.get(), kRoot, 0);
            }
            if (port) {
                const auto path = std::string(kRoot) + "/" + std::to_string(port);
                if (zoo_exists(zk.get(), path.c_str(), 0, nullptr) == ZNONODE) {
                    createNode(zk.get(), path, ZOO_EPHEMERAL);
                }
            } else if (auto found = discover(zk.get()); found && *found != current) {
                current = *found;
                notify(current);
            }
        }
        std::this_thread::sleep_for(500ms);
    }
}
} // namespace

Registry::Registry(std::string hosts, uint16_t port, Notify notify) {
    if (!port && !notify) {
        throw std::invalid_argument("discovery requires a callback");
    }
    zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
    worker_ = std::jthread(refresh, std::move(hosts), port, std::move(notify));
}
} // namespace flowgate::control
