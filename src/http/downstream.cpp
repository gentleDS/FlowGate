#include "http/downstream.h"

#include <muduo/net/EventLoop.h>

#include <algorithm>
#include <charconv>
#include <chrono>

namespace flowgate::http {
namespace {
constexpr std::size_t kHighWater = 256 * 1024;
constexpr std::size_t kLowWater = 64 * 1024;
} // namespace

Downstream::Downstream(const muduo::net::TcpConnectionPtr &connection, Resume resume,
                       PressureStats &stats, AccessLog &log, std::function<void()> wakeRelay)
    : trace(log), resume_(std::move(resume)), stats_(stats), wakeRelay_(std::move(wakeRelay)),
      connection_(connection) {}

bool Downstream::cancelled() const {
    std::lock_guard lock(mutex_);
    return closed_ || connection_.expired();
}

void Downstream::cancel() {
    trace.finish(false);
    {
        std::lock_guard lock(mutex_);
        closed_ = true;
    }
}

bool Downstream::canResume() const {
    std::lock_guard lock(mutex_);
    return pending_ <= kLowWater;
}

void Downstream::endPause(bool timeout, bool resumed) {
    std::lock_guard lock(mutex_);
    if (blocked_) {
        blocked_ = false;
        --stats_.blocked;
        if (timeout)
            ++stats_.timeouts;
        if (resumed)
            ++stats_.resumes;
    }
}

Downstream::Status Downstream::tryWrite(std::string_view head, std::string_view bytes,
                                        bool chunked) {
    auto conn = connection_.lock();
    std::string decorated;
    if (head.starts_with("HTTP/1.1 ")) {
        decorated = trace.decorate(head);
        head = decorated;
    }
    char length[2 * sizeof(std::size_t)];
    std::size_t digits = 0;
    if (chunked) {
        digits = std::to_chars(length, length + sizeof(length), bytes.size(), 16).ptr - length;
    }
    const bool final = !chunked || bytes.empty();
    const auto total = head.size() + (chunked ? digits + bytes.size() + 4 : 0);
    if (!conn || total > kHighWater) {
        return Status::Closed;
    }
    {
        std::lock_guard lock(mutex_);
        if (closed_) {
            return Status::Closed;
        }
        // 为 HTTP 终止块保留空间。暂停时一字节也不接收，恢复后 curl 会重新投递这一段。
        if (pending_ + total > kHighWater - (final ? 0 : 5)) {
            if (final)
                return Status::Closed;
            if (!blocked_) {
                blocked_ = true;
                ++stats_.pauses;
                ++stats_.blocked;
                conn->getLoop()->queueInLoop([self = shared_from_this()] { self->onProgress(); });
            }
            return Status::Paused;
        }
        const bool schedule = staging_.empty();
        // 一次确定整个块的空间。curl 重放暂停的块时不会重复写出长度或正文。
        staging_.reserve(staging_.size() + total);
        staging_.append(head);
        if (chunked) {
            staging_.append(length, digits).append("\r\n").append(bytes).append("\r\n");
        }
        pending_ += total;
        if (!schedule) {
            return Status::Written;
        }
    }
    conn->getLoop()->queueInLoop([self = shared_from_this()] { self->flush(); });
    return Status::Written;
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
    bool wake;
    bool empty;
    {
        std::lock_guard lock(mutex_);
        const auto previous = pending_;
        pending_ = staging_.size() + socketBytes;
        blocked = blocked_ && !closed_;
        belowLow = pending_ <= kLowWater;
        wake = blocked && previous > kLowWater && belowLow;
        empty = pending_ == 0;
    }
    // 只在越过低水位时唤醒一次。先释放锁，避免 relay 回调重入时争用。
    if (wake)
        wakeRelay_();
    if (blocked && !belowLow) {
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
    trace.finish(complete);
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
