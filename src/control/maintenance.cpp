#include "control/maintenance.h"
#include <curl/curl.h>
#include <unistd.h>

#include <condition_variable>
#include <cstdio>
#include <fstream>
#include <memory>

namespace flowgate::control {
namespace {
using namespace std::chrono_literals;

// 校验缓存损坏及端点顺序变动，不承担认证功能。文件只含版本、下标与校验值。
uint64_t checksum(std::string_view data, uint64_t seed = 14695981039346656037ULL) {
    for (unsigned char byte : data)
        seed = (seed ^ byte) * 1099511628211ULL;
    return seed;
}

void restore(RouteTable &routes, const std::string &path, uint64_t fingerprint) {
    std::ifstream file(path, std::ios::binary);
    if (!file)
        return;
    char buffer[4097];
    file.read(buffer, sizeof(buffer));
    const std::string bytes(buffer, file.gcount());
    auto split = bytes.find('\n');
    rpc::Routes value;
    if (file.eof() && !file.bad() && split != std::string::npos) {
        const auto body = bytes.substr(split + 1);
        if (bytes.substr(0, split) == std::to_string(checksum(body, fingerprint)) &&
            value.ParseFromString(body) && routes.apply(value))
            return;
    }
    std::fputs("flowgate: ignoring invalid or incompatible route cache\n", stderr);
}

bool persist(const rpc::Routes &value, const std::string &path, uint64_t fingerprint) {
    const auto body = value.SerializeAsString();
    const auto bytes = std::to_string(checksum(body, fingerprint)) + "\n" + body;
    auto tmp = path + ".XXXXXX";
    const auto fd = mkstemp(tmp.data());
    if (fd < 0)
        return false;
    const bool written =
        write(fd, bytes.data(), bytes.size()) == static_cast<ssize_t>(bytes.size()) &&
        fsync(fd) == 0;
    const bool closed = close(fd) == 0;
    if (written && closed && std::rename(tmp.c_str(), path.c_str()) == 0)
        return true;
    std::remove(tmp.c_str());
    return false;
}

size_t discard(char *, size_t size, size_t count, void *) {
    return size * count;
}

// 同一轮探测并行发出，只访问管理员明确指定的无凭据健康路径，不转发模型密钥。
void probe(RouteTable &routes, const std::vector<std::string> &urls) {
    std::unique_ptr<CURLM, decltype(&curl_multi_cleanup)> pool(curl_multi_init(),
                                                               curl_multi_cleanup);
    if (!pool)
        return;
    std::vector<std::unique_ptr<CURL, decltype(&curl_easy_cleanup)>> handles;
    handles.reserve(urls.size());
    for (const auto &url : urls) {
        auto *handle = curl_easy_init();
        handles.emplace_back(handle, curl_easy_cleanup);
        if (!handle)
            continue;
        curl_easy_setopt(handle, CURLOPT_NOSIGNAL, 1L);
        curl_easy_setopt(handle, CURLOPT_URL, url.c_str());
        curl_easy_setopt(handle, CURLOPT_TIMEOUT_MS, 800L);
        curl_easy_setopt(handle, CURLOPT_WRITEFUNCTION, discard);
        curl_multi_add_handle(pool.get(), handle);
    }
    int running = 0;
    while (curl_multi_perform(pool.get(), &running) == CURLM_OK && running) {
        if (curl_multi_poll(pool.get(), nullptr, 0, 100, nullptr) != CURLM_OK)
            break;
    }
    int remaining = 0;
    while (auto *msg = curl_multi_info_read(pool.get(), &remaining)) {
        if (msg->msg != CURLMSG_DONE)
            continue;
        long code = 0;
        curl_easy_getinfo(msg->easy_handle, CURLINFO_RESPONSE_CODE, &code);
        for (std::size_t i = 0; i < handles.size(); ++i) {
            if (handles[i].get() == msg->easy_handle) {
                routes.health(i, msg->data.result == CURLE_OK && code >= 200 && code < 300);
                break;
            }
        }
    }
    for (auto &handle : handles)
        if (handle)
            curl_multi_remove_handle(pool.get(), handle.get());
}
} // namespace

bool Maintenance::start(RouteTable &routes, const std::vector<http::Upstream> &upstreams,
                        std::string cachePath, const std::string &healthPath) {
    if (cachePath.empty() && healthPath.empty())
        return true;
    std::vector<std::string> urls;
    auto fingerprint = checksum("flowgate-routes-v1");
    for (const auto &upstream : upstreams) {
        fingerprint = checksum(upstream.endpoint + "\n", fingerprint);
        if (healthPath.empty())
            continue;
        if (!healthPath.starts_with('/') || healthPath.starts_with("//") ||
            healthPath.find_first_of("?#\r\n") != std::string::npos)
            return false;
        auto end = upstream.endpoint.find_first_of("/?#", upstream.endpoint.find("://") + 3);
        urls.push_back(upstream.endpoint.substr(0, end) + healthPath);
    }
    if (!cachePath.empty())
        restore(routes, cachePath, fingerprint);
    worker_ = std::jthread([&routes, path = std::move(cachePath), urls = std::move(urls),
                            fingerprint, saved = routes.revision()](std::stop_token stop) mutable {
        std::mutex mutex;
        std::condition_variable_any wake;
        std::unique_lock lock(mutex);
        auto next = std::chrono::steady_clock::now();
        for (;;) {
            if (!path.empty() && saved != routes.revision()) {
                const auto snapshot = routes.snapshot();
                if (persist(snapshot, path, fingerprint))
                    saved = snapshot.revision();
                else
                    std::fputs("flowgate: route cache write failed\n", stderr);
            }
            if (stop.stop_requested())
                break;
            if (!urls.empty() && std::chrono::steady_clock::now() >= next) {
                probe(routes, urls);
                next = std::chrono::steady_clock::now() + 2s;
            }
            wake.wait_for(lock, stop, 250ms, [] { return false; });
        }
    });
    return true;
}
} // namespace flowgate::control
