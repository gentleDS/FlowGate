#include "quota/usage.h"

#include <nlohmann/json.hpp>

namespace flowgate::quota {
namespace {
constexpr std::size_t kLimit = 256 * 1024;
constexpr uint64_t kMaxTokens = 2000000000;
} // namespace

void Usage::parse(std::string_view input) {
    auto value = nlohmann::json::parse(input, nullptr, false);
    if (!value.is_object() || !value.contains("usage") || !value["usage"].is_object())
        return;
    const auto &usage = value["usage"];
    auto count = [&](const char *key) -> std::optional<uint64_t> {
        auto it = usage.find(key);
        if (it == usage.end() || !it->is_number_unsigned() || *it > kMaxTokens)
            return std::nullopt;
        return it->get<uint64_t>();
    };
    if (auto total = count("total_tokens")) {
        actual_ = static_cast<int>(*total);
    } else if (!usage.contains("total_tokens")) {
        auto inputTokens = count("prompt_tokens");
        auto outputTokens = count("completion_tokens");
        if (inputTokens && outputTokens && *inputTokens + *outputTokens <= kMaxTokens)
            actual_ = static_cast<int>(*inputTokens + *outputTokens);
    }
}

void Usage::event() {
    if (data_.empty())
        return;
    if (data_ == "[DONE]")
        done_ = true;
    else
        parse(data_);
    data_.clear();
}

void Usage::line() {
    if (buffer_.empty()) {
        event();
        return;
    }
    if (buffer_.starts_with("data:")) {
        std::string_view part(buffer_);
        part.remove_prefix(5);
        if (part.starts_with(' '))
            part.remove_prefix(1);
        if (!data_.empty())
            data_.push_back('\n');
        data_.append(part);
    }
    buffer_.clear();
}

void Usage::observe(std::string_view bytes, bool streaming) {
    streaming_ = streaming;
    if (overflow_ || done_)
        return;
    if (!streaming) {
        if (buffer_.size() + bytes.size() > kLimit)
            overflow_ = true;
        else
            buffer_.append(bytes);
        return;
    }
    // HTTP 块、SSE 行与完整事件边界互相独立，CRLF 也可能拆成两次回调。
    while (!bytes.empty() && !done_) {
        if (skipLf_) {
            skipLf_ = false;
            if (bytes.front() == '\n') {
                bytes.remove_prefix(1);
                continue;
            }
        }
        const auto end = bytes.find_first_of("\r\n");
        const auto part = bytes.substr(0, end);
        if (data_.size() + buffer_.size() + part.size() > kLimit) {
            overflow_ = true;
            return;
        }
        buffer_.append(part);
        if (end == std::string_view::npos)
            return;
        skipLf_ = bytes[end] == '\r';
        line();
        bytes.remove_prefix(end + 1);
    }
}

std::optional<int> Usage::finish() {
    if (overflow_)
        return std::nullopt;
    if (!streaming_)
        parse(buffer_);
    else if (!done_) {
        line();
        event();
    }
    return actual_;
}
} // namespace flowgate::quota
