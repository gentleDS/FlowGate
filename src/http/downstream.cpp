#include "http/downstream.h"

#include <muduo/net/EventLoop.h>

#include <chrono>

namespace flowgate::http {
namespace {
constexpr std::size_t kHighWater = 256 * 1024;
constexpr std::size_t kLowWater = 64 * 1024;
constexpr auto kSlowClientTimeout = std::chrono::seconds(3);
} // namespace

Downstream::Downstream(const muduo::net::TcpConnectionPtr &connection) : connection_(connection) {}

bool Downstream::cancelled() const {
    std::lock_guard lock(mutex_);
    return closed_ || connection_.expired();
}

void Downstream::cancel() {
    {
        std::lock_guard lock(mutex_);
        closed_ = true;
    }
    writable_.notify_one();
}

bool Downstream::write(std::string_view payload) {
    if (payload.size() > kHighWater) {
        return false;
    }
    {
        std::unique_lock lock(mutex_);
        // 在投递跨线程回调前记账，否则即使 socket 缓冲区很小，待执行队列也可能无限增长。
        if (pending_ + payload.size() > kHighWater &&
            !writable_.wait_for(lock, kSlowClientTimeout,
                                [this] { return closed_ || pending_ <= kLowWater; })) {
            return false;
        }
        if (closed_ || pending_ + payload.size() > kHighWater) {
            return false;
        }
        pending_ += payload.size();
    }

    auto conn = connection_.lock();
    if (!conn) {
        return false;
    }
    conn->getLoop()->queueInLoop([self = shared_from_this(), conn, data = std::string(payload)] {
        if (!conn->connected()) {
            self->cancel();
            return;
        }
        self->inSocketBuffer_ += data.size();
        conn->send(data);
        if (conn->outputBuffer()->readableBytes() == 0) {
            self->onDrained();
        }
    });
    return true;
}

void Downstream::onDrained() {
    auto conn = connection_.lock();
    // 完成回调可能晚于下一次 send，只有实际排空后才能释放本轮占用。
    if (!conn || conn->outputBuffer()->readableBytes() != 0 || inSocketBuffer_ == 0) {
        return;
    }
    {
        std::lock_guard lock(mutex_);
        pending_ -= inSocketBuffer_;
        inSocketBuffer_ = 0;
    }
    writable_.notify_one();
}

void Downstream::finish(bool complete) {
    if (auto conn = connection_.lock()) {
        // 同一工作线程先排入数据再排入结束操作，保持字节顺序。
        conn->getLoop()->queueInLoop([conn, complete] {
            if (complete) {
                conn->shutdown();
                conn->forceCloseWithDelay(5.0);
            } else {
                conn->forceClose();
            }
        });
    }
}

} // namespace flowgate::http
