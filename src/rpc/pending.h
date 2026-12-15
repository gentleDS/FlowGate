#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>

namespace flowgate::rpc {

// 所有入口都由同一个 Muduo EventLoop 调用。超时、回包与断连竞争同一个槽位。
class Pending {
  public:
    using Reply = std::optional<std::string>;
    using Handler = std::function<void(Reply)>;

    uint64_t add(Handler handler) {
        const auto id = ++sequence_;
        calls_.emplace(id, std::move(handler));
        return id;
    }

    bool finish(uint64_t id, Reply reply) {
        // 先移除后执行，防止重复回包或业务回调重入导致二次完成。
        auto call = calls_.extract(id);
        if (call.empty()) {
            return false;
        }
        call.mapped()(std::move(reply));
        return true;
    }

    void disconnect() {
        auto abandoned = std::exchange(calls_, {});
        for (auto &[id, handler] : abandoned) {
            handler(std::nullopt);
        }
    }

  private:
    uint64_t sequence_ = 0;
    std::unordered_map<uint64_t, Handler> calls_;
};

} // namespace flowgate::rpc
