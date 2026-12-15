#include "http/downstream.h"

#include <muduo/net/EventLoop.h>

#include <chrono>

namespace flowgate::http {
namespace {
constexpr std::size_t kHighWater = 256 * 1024;
constexpr std::size_t kLowWater = 64 * 1024;
constexpr auto kSlowClientTimeout = std::chrono::seconds(3);
} // namespace

Downstream::Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume)
    : resume_(std::move(resume)), connection_(connection) {}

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
        const bool schedule = staging_.empty();
        staging_.append(payload);
        pending_ += payload.size();
        if (!schedule) {
            return true;
        }
    }
    auto conn = connection_.lock();
    if (!conn) {
        return false;
    }
    conn->getLoop()->queueInLoop([self = shared_from_this()] { self->flush(); });
    return true;
}

void Downstream::flush() {
    auto conn = connection_.lock();
    if (!conn || !conn->connected()) {
        cancel();
        return;
    }
    {
        std::lock_guard lock(mutex_);
        staging_.swap(sending_);
    }
    inSocketBuffer_ += sending_.size();
    conn->send(sending_);
    sending_.clear();
    onDrained();
}

void Downstream::onDrained() {
    auto conn = connection_.lock();
    // 完成回调可能晚于下一次 send，只有实际排空后才能释放本轮占用。
    if (!conn || !conn->connected() || conn->outputBuffer()->readableBytes() != 0) {
        return;
    }
    if (inSocketBuffer_) {
        {
            std::lock_guard lock(mutex_);
            pending_ -= inSocketBuffer_;
            inSocketBuffer_ = 0;
        }
        writable_.notify_one();
    }
    if (awaitingDrain_) {
        awaitingDrain_ = false;
        resume_(conn);
    }
}

void Downstream::finish(bool complete, bool reusable) {
    if (auto conn = connection_.lock()) {
        // 与 flush 在同一工作线程投递。只有终止块已经交给内核才允许解析下一条请求。
        conn->getLoop()->queueInLoop([self = shared_from_this(), conn, complete, reusable] {
            if (!conn->connected()) {
                return;
            }
            if (!complete) {
                conn->forceClose();
            } else if (!reusable) {
                conn->shutdown();
                conn->forceCloseWithDelay(5.0);
            } else {
                self->awaitingDrain_ = true;
                self->onDrained();
                if (self->awaitingDrain_) {
                    // 定时器只属于这条响应，不能误关已复用的连接。
                    conn->getLoop()->runAfter(5.0, [weak = std::weak_ptr(self)] {
                        if (auto output = weak.lock(); output && output->awaitingDrain_) {
                            if (auto client = output->connection_.lock()) {
                                client->forceClose();
                            }
                        }
                    });
                }
            }
        });
    }
}
} // namespace flowgate::http
