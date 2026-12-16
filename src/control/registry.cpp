// Adapted from Krpc/src/zookeeperutil.cc, GPL-3.0. See ../rpc/COPYING.
// FlowGate 2026-12-15: bounded refresh, session renewal, no global connection state.
#include "control/registry.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <zookeeper/zookeeper.h>

namespace flowgate::control {
namespace {
using namespace std::chrono_literals;
constexpr char kRoot[] = "/flowgate-local-control";
using Handle = std::unique_ptr<zhandle_t, decltype(&zookeeper_close)>;

struct Events {
    std::mutex mutex;
    std::condition_variable_any changed;
    bool pending = false;
};

// ZooKeeper 回调线程只合并通知。刷新及一次性 Watch 的重新注册由专用线程完成。
void onSession(zhandle_t *, int, int, const char *, void *context) {
    auto &events = *static_cast<Events *>(context);
    std::lock_guard lock(events.mutex);
    events.pending = true;
    events.changed.notify_one();
}

bool createNode(zhandle_t *zk, const std::string &path, int flags) {
    const int code =
        zoo_create(zk, path.c_str(), nullptr, 0, &ZOO_OPEN_ACL_UNSAFE, flags, nullptr, 0);
    return code == ZOK || code == ZNODEEXISTS;
}

std::optional<Endpoints> discover(zhandle_t *zk, const Endpoints &allowed) {
    String_vector nodes{};
    if (zoo_get_children(zk, kRoot, 1, &nodes) != ZOK) {
        return std::nullopt;
    }
    // ZooKeeper 只报告存活状态。远程地址必须来自网关本地配置，不能由节点名指定。
    Endpoints live;
    if (!allowed.empty()) {
        for (const auto &peer : allowed) {
            const auto name = peer.name();
            for (int i = 0; i < nodes.count; ++i) {
                if (nodes.data[i] == name) {
                    live.push_back(peer);
                    break;
                }
            }
        }
    } else {
        // 兼容旧版本机发现，仅选择最小的数字端口。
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
        if (port) {
            live.push_back({"127.0.0.1", port});
        }
    }
    deallocate_String_vector(&nodes);
    return live;
}

void refresh(std::stop_token stop, std::string hosts, Endpoint local, Endpoints allowed,
             Registry::Notify notify) {
    Events events; // 先构造后销毁，保证 zookeeper_close 完成前回调上下文有效。
    Handle zk(nullptr, zookeeper_close);
    Endpoints current;
    while (!stop.stop_requested()) {
        if (!zk || is_unrecoverable(zk.get())) {
            zk.reset(zookeeper_init(hosts.c_str(), onSession, 5000, nullptr, &events, 0));
        }
        bool watching = false;
        if (zk && zoo_state(zk.get()) == ZOO_CONNECTED_STATE) {
            if (zoo_exists(zk.get(), kRoot, 0, nullptr) == ZNONODE) {
                createNode(zk.get(), kRoot, 0);
            }
            if (local.port) {
                const auto path = std::string(kRoot) + "/" + local.name();
                if (zoo_exists(zk.get(), path.c_str(), 1, nullptr) == ZNONODE) {
                    createNode(zk.get(), path, ZOO_EPHEMERAL);
                }
                watching = true;
            } else if (auto found = discover(zk.get(), allowed)) {
                watching = true;
                if (*found != current) {
                    current = *found;
                    notify(current);
                }
            }
        }
        std::unique_lock lock(events.mutex);
        events.changed.wait_for(lock, stop, watching ? 10000ms : 500ms,
                                [&] { return events.pending; });
        events.pending = false;
    }
}
} // namespace

Registry::Registry(std::string hosts, Endpoint local) {
    if (!local.port) {
        throw std::invalid_argument("registration requires a port");
    }
    zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
    worker_ = std::jthread(refresh, std::move(hosts), std::move(local), Endpoints{}, Notify{});
}

Registry::Registry(std::string hosts, Endpoints allowed, Notify notify) {
    if (!notify) {
        throw std::invalid_argument("discovery requires a callback");
    }
    zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
    worker_ =
        std::jthread(refresh, std::move(hosts), Endpoint{}, std::move(allowed), std::move(notify));
}
} // namespace flowgate::control
