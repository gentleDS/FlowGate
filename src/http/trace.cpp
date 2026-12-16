#include "http/trace.h"
#include <charconv>
#include <cstdio>
#include <random>

namespace flowgate::http {
AccessLog::AccessLog(bool enabled) {
    if (!enabled)
        return;
    writer_ = std::jthread([this](std::stop_token stop) {
        for (;;) {
            std::deque<std::string> batch;
            {
                std::unique_lock lock(mutex_);
                changed_.wait(lock, stop, [&] { return !pending_.empty(); });
                if (pending_.empty())
                    return;
                batch.swap(pending_);
            }
            for (const auto &line : batch)
                std::fputs(line.c_str(), stderr);
        }
    });
}

void AccessLog::append(std::string line) {
    {
        std::lock_guard lock(mutex_);
        if (pending_.size() >= 4096) {
            ++dropped_;
            return;
        }
        pending_.push_back(std::move(line));
    }
    changed_.notify_one();
}

Trace::Trace(AccessLog &log) : log_(log) {
    static const auto prefix =
        std::to_string(std::random_device{}()) + "-" + std::to_string(std::random_device{}()) + "-";
    static std::atomic<uint64_t> next{0};
    id_ = prefix + std::to_string(++next);
}

std::string Trace::decorate(std::string_view response) {
    int status = 0;
    if (response.size() >= 12)
        std::from_chars(response.data() + 9, response.data() + 12, status);
    status_ = status;
    auto text = std::string(response);
    text.insert(text.find("\r\n") + 2, "X-Request-ID: " + id_ + "\r\n");
    return text;
}

void Trace::finish(bool complete) {
    if (!started_ || !log_.enabled() || finished_.test_and_set())
        return;
    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - start_)
                        .count();
    log_.append("{\"request_id\":\"" + id_ + "\",\"status\":" + std::to_string(status_.load()) +
                ",\"complete\":" + (complete ? "true" : "false") +
                ",\"elapsed_us\":" + std::to_string(us) + "}\n");
}
} // namespace flowgate::http
