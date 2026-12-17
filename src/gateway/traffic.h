#pragma once
#include "http/relay.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <mutex>
#include <ostream>

namespace flowgate::gateway {

// 只按固定的端点下标和队列类型聚合，避免客户端传入的模型名或密钥产生无界标签。
class Traffic {
    struct Histogram {
        static constexpr std::array<uint64_t, 14> bounds{
            1, 5, 10, 25, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000};
        std::array<uint64_t, bounds.size() + 1> buckets{};
        uint64_t sum = 0;
        void observe(uint64_t ms) {
            ++buckets[std::lower_bound(bounds.begin(), bounds.end(), ms) - bounds.begin()];
            sum += ms;
        }
        void render(std::ostream &out, const char *name, const std::string &labels) const {
            uint64_t count = 0;
            for (std::size_t i = 0; i < buckets.size(); ++i) {
                count += buckets[i];
                out << name << "_bucket{" << labels << ",le=\""
                    << (i == bounds.size() ? "+Inf" : std::to_string(bounds[i])) << "\"} " << count
                    << '\n';
            }
            out << name << "_sum{" << labels << "} " << sum << '\n'
                << name << "_count{" << labels << "} " << count << '\n';
        }
    };
    struct Endpoint {
        Histogram first;
        uint64_t attempts = 0, failed = 0, limited = 0;
    };
    struct Snapshot {
        std::array<Histogram, 2> queues{};
        std::array<Endpoint, 64> endpoints{};
        uint64_t cancellations = 0;
    };
    mutable std::mutex mutex_;
    Snapshot data_;

  public:
    void dequeued(bool batch, std::chrono::steady_clock::duration delay) {
        std::lock_guard guard(mutex_);
        data_.queues[batch].observe(
            std::chrono::duration_cast<std::chrono::milliseconds>(delay).count());
    }
    void cancelling() {
        std::lock_guard guard(mutex_);
        ++data_.cancellations;
    }
    void completed(std::size_t index, const http::Result &result) {
        std::lock_guard guard(mutex_);
        auto &endpoint = data_.endpoints.at(index);
        ++endpoint.attempts;
        endpoint.failed += result.upstreamFailed;
        endpoint.limited += result.limited;
        if (result.firstBodyMs && !result.upstreamFailed && !result.limited)
            endpoint.first.observe(result.firstBodyMs);
    }
    void render(std::ostream &out) const {
        Snapshot copy;
        {
            std::lock_guard guard(mutex_);
            copy = data_;
        }
        out << "# TYPE flowgate_cancellation_requests_total "
               "counter\nflowgate_cancellation_requests_total "
            << copy.cancellations << '\n';
        out << "# TYPE flowgate_queue_wait_ms histogram\n";
        copy.queues[0].render(out, "flowgate_queue_wait_ms", "lane=\"chat\"");
        copy.queues[1].render(out, "flowgate_queue_wait_ms", "lane=\"batch\"");
        out << "# TYPE flowgate_upstream_first_body_ms histogram\n"
            << "# TYPE flowgate_upstream_finished_total counter\n"
            << "# TYPE flowgate_upstream_failures_total counter\n"
            << "# TYPE flowgate_upstream_limited_total counter\n";
        for (std::size_t i = 0; i < copy.endpoints.size(); ++i) {
            const auto &item = copy.endpoints[i];
            if (!item.attempts)
                continue;
            const auto label = "endpoint=\"" + std::to_string(i) + "\"";
            item.first.render(out, "flowgate_upstream_first_body_ms", label);
            out << "flowgate_upstream_finished_total{" << label << "} " << item.attempts << '\n'
                << "flowgate_upstream_failures_total{" << label << "} " << item.failed << '\n'
                << "flowgate_upstream_limited_total{" << label << "} " << item.limited << '\n';
        }
    }
};
} // namespace flowgate::gateway
