#include "http/relay.h"

#include <curl/curl.h>

#include <algorithm>
#include <cstdio>
#include <deque>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_map>

namespace flowgate::http {
namespace {

std::string responseHead(CURL *handle, bool keepAlive, bool &bodyAllowed) {
    long status = 0;
    char *type = nullptr;
    curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &status);
    curl_easy_getinfo(handle, CURLINFO_CONTENT_TYPE, &type);

    // 上游响应已由 curl 去除分块编码。下游重新分帧，只复制允许的媒体类型。
    const bool stream = type && std::string_view(type).starts_with("text/event-stream");
    bodyAllowed = status != 204 && status != 304;
    const std::string framing = bodyAllowed ? "Transfer-Encoding: chunked\r\n" : "";
    curl_off_t retry = 0;
    if (status == 429 || status == 503)
        curl_easy_getinfo(handle, CURLINFO_RETRY_AFTER, &retry);
    const std::string delay = retry > 0 ? "Retry-After: " + std::to_string(retry) + "\r\n" : "";
    return "HTTP/1.1 " + std::to_string(status) +
           " Response\r\nContent-Type: " + (stream ? "text/event-stream" : "application/json") +
           "\r\n" + framing + delay + "Connection: " + (keepAlive ? "keep-alive" : "close") +
           "\r\n\r\n";
}

struct Headers {
    curl_slist *list = nullptr;
    ~Headers() {
        curl_slist_free_all(list);
    }

    void add(const std::string &value) {
        auto *appended = curl_slist_append(list, value.c_str());
        if (!appended) {
            throw std::bad_alloc();
        }
        list = appended;
    }
};

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct Exchange {
    Transfer request;
    Headers headers;
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> easy{curl_easy_init(), curl_easy_cleanup};
    const Clock::time_point submitted = Clock::now();
    Clock::time_point last = submitted;
    uint32_t firstBodyMs = 0;
    Clock::time_point pausedAt{};
    bool started = false;
    bool streaming = false;
    bool bodyAllowed = true;

    explicit Exchange(Transfer transfer) : request(std::move(transfer)) {}

    Downstream::Status send(std::string_view bytes) {
        std::string head;
        if (!started) {
            if (!bytes.empty() && !firstBodyMs) {
                const auto ms =
                    std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - submitted)
                        .count();
                firstBodyMs = static_cast<uint32_t>(std::clamp<int64_t>(ms, 1, 3600000));
            }
            head = responseHead(easy.get(), request.keepAlive, bodyAllowed);
            streaming = head.find("text/event-stream") != std::string::npos;
        }
        // curl 的回调缓冲只在本次调用中有效。直接交给下游组帧，避免中间正文副本。
        const auto status = request.output->tryWrite(head, bytes, bodyAllowed);
        if (status == Downstream::Status::Written) {
            started = true;
            last = Clock::now();
            // curl 解暂停会重放未消费的回调，只有已入队的数据参与一次用量解析。
            if (request.observe && !bytes.empty())
                request.observe(bytes, streaming);
        } else if (status == Downstream::Status::Paused) {
            pausedAt = Clock::now();
        }
        return status;
    }

    static size_t receive(char *data, size_t size, size_t count, void *context) noexcept {
        const auto n = size * count;
        if (!n)
            return 0;
        try {
            auto status = static_cast<Exchange *>(context)->send({data, n});
            if (status == Downstream::Status::Paused)
                return CURL_WRITEFUNC_PAUSE;
            if (status == Downstream::Status::Written)
                return n;
        } catch (...) {
            // 异常不能跨越 C 接口。
        }
        return 0;
    }

    void configure(const Timeouts &timeouts) {
        if (!easy)
            throw std::bad_alloc();
        headers.add("Content-Type: application/json");
        headers.add("Accept: application/json, text/event-stream");
        headers.add("Expect:");
        headers.add("X-Request-ID: " + request.output->trace.id());
        if (!request.upstream.bearer.empty()) {
            headers.add("Authorization: Bearer " + request.upstream.bearer);
        }
        auto set = [&](CURLoption key, auto value) {
            if (curl_easy_setopt(easy.get(), key, value) != CURLE_OK)
                throw std::runtime_error("curl option unavailable");
        };
        set(CURLOPT_URL, request.upstream.endpoint.c_str());
        set(CURLOPT_PROTOCOLS_STR, "http,https");
        set(CURLOPT_NOSIGNAL, 1L);
        set(CURLOPT_TCP_KEEPALIVE, 1L);
        set(CURLOPT_MAXAGE_CONN, 60L);
        set(CURLOPT_HTTPHEADER, headers.list);
        set(CURLOPT_POSTFIELDS, request.body.data());
        set(CURLOPT_POSTFIELDSIZE, static_cast<long>(request.body.size()));
        set(CURLOPT_CONNECTTIMEOUT_MS, timeouts.connectMs);
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(request.deadline - Clock::now())
                .count();
        set(CURLOPT_TIMEOUT_MS, std::max(1L, static_cast<long>(remaining)));
        set(CURLOPT_WRITEFUNCTION, &receive);
        set(CURLOPT_WRITEDATA, this);
    }

    Result result(CURLcode code, bool local) {
        if (request.output->cancelled())
            return {false, false};
        if (code == CURLE_OK) {
            long status = 0;
            curl_easy_getinfo(easy.get(), CURLINFO_RESPONSE_CODE, &status);
            curl_off_t retry = 0;
            if (status == 429 || status == 503)
                curl_easy_getinfo(easy.get(), CURLINFO_RETRY_AFTER, &retry);
            return {send({}) == Downstream::Status::Written,
                    status >= 500,
                    request.keepAlive,
                    true,
                    static_cast<long>(std::clamp<curl_off_t>(retry, 0, 3600)),
                    firstBodyMs,
                    status == 429};
        }
        const bool failed = !local && code != CURLE_WRITE_ERROR;
        if (started)
            return {false, failed};
        const auto error = code == CURLE_OPERATION_TIMEDOUT ? errorResponse(504, "upstream timeout")
                           : local ? errorResponse(503, "relay unavailable")
                                   : errorResponse(502, "upstream error");
        return {request.output->write(error), failed};
    }
};
} // namespace

std::string errorResponse(int status, std::string_view reason) {
    std::string body = "{\"error\":\"" + std::string(reason) + "\"}";
    return "HTTP/1.1 " + std::to_string(status) +
           " Error\r\nConnection: close\r\n"
           "Content-Type: application/json\r\nContent-Length: " +
           std::to_string(body.size()) + "\r\n\r\n" + body;
}

struct Relay::Impl {
    const Timeouts timeouts;
    std::unique_ptr<CURLM, decltype(&curl_multi_cleanup)> multi{curl_multi_init(),
                                                                curl_multi_cleanup};
    std::mutex mutex;
    std::deque<Transfer> pending;
    std::unordered_map<CURL *, std::unique_ptr<Exchange>> active;
    std::jthread thread;

    Impl(Timeouts settings, long capacity) : timeouts(settings) {
        if (!multi ||
            curl_multi_setopt(multi.get(), CURLMOPT_MAX_TOTAL_CONNECTIONS, capacity) != CURLM_OK ||
            curl_multi_setopt(multi.get(), CURLMOPT_MAXCONNECTS, capacity) != CURLM_OK) {
            throw std::runtime_error("cannot initialize curl pool");
        }
        thread = std::jthread([this](std::stop_token stop) { run(stop); });
    }
    ~Impl() {
        thread.request_stop();
        curl_multi_wakeup(multi.get());
        thread.join();
    }

    void accept() {
        std::deque<Transfer> batch;
        {
            std::lock_guard lock(mutex);
            batch.swap(pending);
        }
        for (auto &request : batch) {
            auto exchange = std::make_unique<Exchange>(std::move(request));
            auto &transfer = exchange->request;
            if (transfer.output->cancelled() || Clock::now() >= transfer.deadline) {
                bool sent = !transfer.output->cancelled() &&
                            transfer.output->write(errorResponse(504, "request timeout"));
                transfer.done({sent, false});
                continue;
            }
            try {
                exchange->configure(timeouts);
            } catch (const std::exception &) {
                transfer.done(exchange->result(CURLE_FAILED_INIT, true));
                continue;
            }
            auto *handle = exchange->easy.get();
            if (curl_multi_add_handle(multi.get(), handle) != CURLM_OK) {
                transfer.done(exchange->result(CURLE_FAILED_INIT, true));
                continue;
            }
            active.emplace(handle, std::move(exchange));
        }
    }

    void finish(CURL *handle, CURLcode code, bool local = false) {
        auto node = active.extract(handle);
        if (node.empty())
            return;
        curl_multi_remove_handle(multi.get(), handle);
        auto &exchange = *node.mapped();
        exchange.request.output->endPause(code == CURLE_OPERATION_TIMEDOUT, false);
        exchange.request.done(exchange.result(code, local));
    }

    // 暂停只影响当前 easy handle。下游等待不计入上游空闲时长，仍受总时限约束。
    void checkDeadlines() {
        const auto now = Clock::now();
        for (auto it = active.begin(); it != active.end();) {
            auto &[handle, entry] = *it++;
            auto &x = *entry;
            auto &out = x.request.output;
            if (out->cancelled()) {
                finish(handle, CURLE_ABORTED_BY_CALLBACK, true);
            } else if (x.pausedAt != Clock::time_point{}) {
                if (now >= x.request.deadline || now - x.pausedAt >= 3s) {
                    finish(handle, CURLE_OPERATION_TIMEDOUT, true);
                } else if (out->canResume()) {
                    out->endPause(false, true);
                    x.pausedAt = {};
                    x.last = now;
                    // 可能同步重入 receive，必须在解暂停前更新状态。
                    if (curl_easy_pause(handle, CURLPAUSE_CONT) != CURLE_OK)
                        finish(handle, CURLE_WRITE_ERROR, true);
                }
            } else {
                const auto limit = x.started ? timeouts.idleMs : timeouts.firstMs;
                if (now >= x.request.deadline ||
                    (limit && now - x.last >= std::chrono::milliseconds(limit)))
                    finish(handle, CURLE_OPERATION_TIMEDOUT);
            }
        }
    }

    void run(std::stop_token stop) {
        while (!stop.stop_requested()) {
            accept();
            int running = 0;
            if (curl_multi_perform(multi.get(), &running) != CURLM_OK) {
                while (!active.empty())
                    finish(active.begin()->first, CURLE_FAILED_INIT, true);
            }
            int left = 0;
            while (auto *message = curl_multi_info_read(multi.get(), &left)) {
                if (message->msg == CURLMSG_DONE)
                    finish(message->easy_handle, message->data.result);
            }
            checkDeadlines();
            // 有在途请求时限制取消延迟，空闲时靠跨线程 wakeup 唤醒。
            curl_multi_poll(multi.get(), nullptr, 0, active.empty() ? 1000 : 20, nullptr);
        }
        accept();
        while (!active.empty())
            finish(active.begin()->first, CURLE_ABORTED_BY_CALLBACK, true);
    }
};

Relay::Relay(Timeouts timeouts, std::size_t capacity)
    : impl_(std::make_unique<Impl>(timeouts, static_cast<long>(capacity))) {}
Relay::~Relay() = default;
void Relay::submit(Transfer request) {
    {
        std::lock_guard lock(impl_->mutex);
        impl_->pending.push_back(std::move(request));
    }
    wake();
}
void Relay::wake() {
    // 这是 curl multi 唯一允许从 I/O 线程触发的操作，实际恢复仍由 relay 线程完成。
    curl_multi_wakeup(impl_->multi.get());
}
} // namespace flowgate::http
