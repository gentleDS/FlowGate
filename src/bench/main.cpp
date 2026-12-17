// 只向本机测试端点发送合成数据。发起时刻独立于前一个请求是否完成。
#include <curl/curl.h>

#include <array>
#include <chrono>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct Sample {
    Clock::time_point start;
    std::string received;
    long firstUs = -1;
    long totalUs = 0;
    long launchLagUs = 0;
    long status = 0;
    bool success = false;
};

long elapsed(Clock::time_point begin) {
    return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
}

size_t onBytes(char *ptr, size_t size, size_t count, void *data) noexcept {
    auto &sample = *static_cast<Sample *>(data);
    const auto n = size * count;
    if (sample.received.size() + n > 4096) {
        return 0;
    }
    sample.received.append(ptr, n);
    // 首次读回调可能只收到半个事件，应测完整首条内容的到达时间。
    if (sample.firstUs < 0 && sample.received.starts_with("data: hello\n\n")) {
        sample.firstUs = elapsed(sample.start);
    }
    return n;
}

void sendOne(Sample &sample, bool batch, bool direct, Clock::time_point scheduled) {
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> handle(curl_easy_init(), curl_easy_cleanup);
    if (!handle) {
        return;
    }
    sample.received.reserve(4096);
    const char *auth = direct  ? "Authorization: Bearer mock-upstream"
                       : batch ? "Authorization: Bearer batch"
                               : "Authorization: Bearer chat";
    std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> headers(
        curl_slist_append(nullptr, auth), curl_slist_free_all);
    auto *client = handle.get();
    curl_easy_setopt(client, CURLOPT_URL,
                     direct ? "http://127.0.0.1:9001/v1/chat/completions"
                            : "http://127.0.0.1:8080/v1/chat/completions");
    curl_easy_setopt(client, CURLOPT_NOPROXY, "*");
    curl_easy_setopt(client, CURLOPT_HTTPHEADER, headers.get());
    curl_easy_setopt(client, CURLOPT_POSTFIELDS,
                     batch ? R"({"stream":true,"bench":"batch"})"
                           : R"({"stream":true,"bench":"chat"})");
    curl_easy_setopt(client, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(client, CURLOPT_TIMEOUT_MS, 4000L);
    curl_easy_setopt(client, CURLOPT_WRITEFUNCTION, onBytes);
    curl_easy_setopt(client, CURLOPT_WRITEDATA, &sample);
    std::this_thread::sleep_until(scheduled);
    sample.start = Clock::now();
    sample.launchLagUs =
        std::chrono::duration_cast<std::chrono::microseconds>(sample.start - scheduled).count();
    const auto code = curl_easy_perform(client);
    sample.totalUs = elapsed(sample.start);
    curl_easy_getinfo(client, CURLINFO_RESPONSE_CODE, &sample.status);
    sample.success = code == CURLE_OK && sample.status == 200 && sample.firstUs >= 0 &&
                     sample.received.ends_with("data: [DONE]\n\n");
}
} // namespace

int main(int argc, char **argv) {
    if (argc != 2 ||
        (std::string_view(argv[1]) != "direct" && std::string_view(argv[1]) != "gateway")) {
        std::cerr << "usage: flowbench direct|gateway\n";
        return 2;
    }
    if (curl_global_init(CURL_GLOBAL_DEFAULT) != CURLE_OK) {
        return 1;
    }
    const auto begin = Clock::now() + 80ms;
    std::array<Sample, 16> samples;
    {
        // 每个线程独占一个结果槽位，全部 join 后再输出，避免锁和日志干扰计时。
        std::vector<std::jthread> threads;
        for (int i = 0; i < 16; ++i) {
            const auto offset = i < 10 ? 0ms : 30ms + 10ms * (i - 10);
            threads.emplace_back(sendOne, std::ref(samples[i]), i < 10,
                                 std::string_view(argv[1]) == "direct", begin + offset);
        }
    }
    curl_global_cleanup();
    for (int i = 0; i < 16; ++i) {
        const auto &sample = samples[i];
        std::cout << (i < 10 ? "batch" : "chat") << ',' << sample.firstUs << ',' << sample.totalUs
                  << ',' << sample.launchLagUs << ',' << sample.status << ',' << sample.success
                  << '\n';
    }
}
