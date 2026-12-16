#include "http/downstream.h"

#include <muduo/net/EventLoop.h>

#include <algorithm>
#include <chrono>

namespace flowgate::http {
namespace {
constexpr std::size_t kHighWater = 256 * 1024;
constexpr std::size_t kLowWater = 64 * 1024;
constexpr auto kSlowClientTimeout = std::chrono::seconds(3);
} // namespace

Downstream::Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume,
                       PressureStats &stats)
    : resume_(std::move(resume)), stats_(stats), connection_(connection) {}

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

bool Downstream::write(std::string_view payload, Clock::time_point deadline) {
    auto conn = connection_.lock();
    if (!conn || payload.size() > kHighWater) {
        return false;
    }
    {
        std::unique_lock lock(mutex_);
        // 在投递跨线程回调前记账，否则即使 socket 缓冲区很小，待执行队列也可能无限增长。
        if (!closed_ && pending_ + payload.size() > kHighWater) {
            const auto until = std::min(deadline, Clock::now() + kSlowClientTimeout);
            conn->getLoop()->queueInLoop([self = shared_from_this()] { self->onProgress(); });
            blocked_ = true;
            ++stats_.pauses;
            ++stats_.blocked;
            const bool ready = writable_.wait_until(lock, until, [this, size = payload.size()] {
                return closed_ || (pending_ <= kLowWater && pending_ + size <= kHighWater);
            });
            blocked_ = false;
            --stats_.blocked;
            if (!ready) {
                ++stats_.timeouts;
                return false;
            }
            if (!closed_) {
                ++stats_.resumes;
            }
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
    conn->send(sending_);
    sending_.clear();
    onProgress();
}

void Downstream::onProgress() {
    auto conn = connection_.lock();
    if (!conn || !conn->connected()) {
        return;
    }
    // 仅 I/O 线程读取 Muduo 缓冲区。此处发送批次已交给 send，不重复计入 pending。
    const auto socketBytes = conn->outputBuffer()->readableBytes();
    bool blocked;
    bool belowLow;
    bool empty;
    {
        std::lock_guard lock(mutex_);
        pending_ = staging_.size() + socketBytes;
        blocked = blocked_ && !closed_;
        belowLow = pending_ <= kLowWater;
        empty = pending_ == 0;
    }
    if (blocked) {
        if (belowLow) {
            writable_.notify_one();
        }
        // Muduo 仅在完全排空时通知。停读期间按需复查，跨过低水位即可恢复生产。
        // 快速客户端不产生定时器，已有探针时不会重复注册。
        if (socketBytes && !probeScheduled_) {
            probeScheduled_ = true;
            conn->getLoop()->runAfter(0.02, [weak = weak_from_this()] {
                if (auto self = weak.lock()) {
                    self->probeScheduled_ = false;
                    self->onProgress();
                }
            });
        }
    }
    if (awaitingDrain_ && empty) {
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
                self->onProgress();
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
