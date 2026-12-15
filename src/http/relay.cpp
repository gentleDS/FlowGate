#include "http/relay.h"

#include <curl/curl.h>

#include <charconv>
#include <memory>
#include <stdexcept>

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
    return "HTTP/1.1 " + std::to_string(status) +
           " Response\r\nContent-Type: " + (stream ? "text/event-stream" : "application/json") +
           "\r\n" + framing + "Connection: " + (keepAlive ? "keep-alive" : "close") + "\r\n\r\n";
}

struct Exchange {
    CURL *handle;
    const Output &output;
    bool started = false;
    std::string frame;
    bool streaming = false;
    bool bodyAllowed = true;

    // 每个回调块是字节片段，既不按换行拆 JSON，也不假设它恰好是一条 SSE 事件。
    bool send(std::string_view bytes) {
        frame.clear();
        if (!started) {
            frame = responseHead(handle, output.keepAlive, bodyAllowed);
            streaming = frame.find("text/event-stream") != std::string::npos;
            started = true;
        }
        if (!bodyAllowed) {
            return bytes.empty() && output.write(frame);
        }
        if (output.observe && !bytes.empty()) {
            output.observe(bytes, streaming);
        }
        char length[32];
        auto result = std::to_chars(length, length + sizeof(length), bytes.size(), 16);
        frame.append(length, result.ptr);
        frame.append("\r\n").append(bytes).append("\r\n");
        return output.write(frame);
    }
};

size_t receive(char *data, size_t size, size_t count, void *context) noexcept {
    const auto n = size * count;
    try {
        if (n && static_cast<Exchange *>(context)->send({data, n})) {
            return n;
        }
    } catch (...) {
        // 异常不能跨越 libcurl 的 C 回调边界。
    }
    return 0;
}

int progress(void *context, curl_off_t, curl_off_t, curl_off_t, curl_off_t) noexcept {
    return static_cast<const Output *>(context)->cancelled() ? 1 : 0;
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

} // namespace

std::string errorResponse(int status, std::string_view reason) {
    std::string body = "{\"error\":\"" + std::string(reason) + "\"}";
    return "HTTP/1.1 " + std::to_string(status) +
           " Error\r\nConnection: close\r\n"
           "Content-Type: application/json\r\nContent-Length: " +
           std::to_string(body.size()) + "\r\n\r\n" + body;
}

Result relay(const Upstream &upstream, const std::string &body, const Output &output,
             std::chrono::milliseconds timeout) {
    if (output.cancelled()) {
        return {false, false};
    }
    if (timeout.count() <= 0) {
        return {output.write(errorResponse(504, "queue timeout")), false};
    }
    // 一个线程只操作自己的 easy handle。reset 清理请求参数，保留该线程的连接缓存。
    thread_local std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> client(curl_easy_init(),
                                                                            curl_easy_cleanup);
    auto *handle = client.get();
    if (!handle) {
        return {output.write(errorResponse(503, "upstream unavailable")), false};
    }
    curl_easy_reset(handle);
    Headers headers;
    headers.add("Content-Type: application/json");
    headers.add("Accept: application/json, text/event-stream");
    headers.add("Expect:");
    if (!upstream.bearer.empty()) {
        headers.add("Authorization: Bearer " + upstream.bearer);
    }
    Exchange exchange{handle, output, false, {}};
    curl_easy_setopt(handle, CURLOPT_URL, upstream.endpoint.c_str());
    curl_easy_setopt(handle, CURLOPT_PROTOCOLS_STR, "http,https");
    // 单工作线程复用固定数量的上游连接，闲置过久则重新建连。
    curl_easy_setopt(handle, CURLOPT_MAXCONNECTS, 8L);
    curl_easy_setopt(handle, CURLOPT_MAXAGE_CONN, 60L);
    curl_easy_setopt(handle, CURLOPT_TCP_KEEPALIVE, 1L);
    curl_easy_setopt(handle, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(handle, CURLOPT_HTTPHEADER, headers.list);
    curl_easy_setopt(handle, CURLOPT_POSTFIELDS, body.data());
    curl_easy_setopt(handle, CURLOPT_POSTFIELDSIZE, static_cast<long>(body.size()));
    curl_easy_setopt(handle, CURLOPT_CONNECTTIMEOUT_MS, 2000L);
    curl_easy_setopt(handle, CURLOPT_TIMEOUT_MS, static_cast<long>(timeout.count()));
    curl_easy_setopt(handle, CURLOPT_WRITEFUNCTION, receive);
    curl_easy_setopt(handle, CURLOPT_WRITEDATA, &exchange);
    curl_easy_setopt(handle, CURLOPT_XFERINFOFUNCTION, progress);
    curl_easy_setopt(handle, CURLOPT_XFERINFODATA, &output);
    curl_easy_setopt(handle, CURLOPT_NOPROGRESS, 0L);
    const auto code = curl_easy_perform(handle);
    if (code == CURLE_OK) {
        long status = 0;
        curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &status);
        return {exchange.send({}), status >= 500, output.keepAlive,
                true}; // 仅完整响应才有 HTTP chunked 终止块。
    }
    if (exchange.started || output.cancelled()) {
        return {false, !output.cancelled() && code != CURLE_WRITE_ERROR};
    }
    return {output.write(code == CURLE_OPERATION_TIMEDOUT ? errorResponse(504, "upstream timeout")
                                                          : errorResponse(502, "upstream error")),
            true};
}

} // namespace flowgate::http
