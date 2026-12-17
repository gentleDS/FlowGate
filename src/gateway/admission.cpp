#include "gateway/admission.h"

namespace flowgate::gateway {
namespace {
using Clock = std::chrono::steady_clock;
#ifdef FLOWGATE_REDIS
Rejected exceeded(const quota::Budget &budget) {
    return {429, std::string(budget.deniedScope()) +
                     (budget.concurrencyDenied() ? " concurrency exceeded" : " quota exceeded")};
}
#endif
} // namespace

Admission admit(const Configuration &config, control::RouteTable &routes, const Application &app,
                const std::string &body, Clock::time_point deadline,
                const http::Downstream &output) {
    uint64_t allowed = UINT64_MAX;
#ifdef FLOWGATE_REDIS
    auto budget = std::make_shared<quota::Budget>(config.redis, app.budget, app.id);
    if (!budget->prepare(body))
        return Rejected{400, "invalid request or output token limit"};
    const quota::Scope *model = nullptr;
    if (!config.models.empty()) {
        auto found = config.models.find(budget->model());
        if (found == config.models.end())
            return Rejected{400, "unknown model"};
        model = &found->second.scope;
        allowed = found->second.endpoints;
    }
#else
    (void)config;
    (void)app;
    (void)body;
#endif
    for (unsigned attempt = 1;; ++attempt) {
        const auto now = Clock::now();
        if (now >= deadline || output.cancelled())
            return Rejected{504, "request timeout"};
        auto lease = routes.acquire(now, allowed);
        if (!lease) {
#ifdef FLOWGATE_REDIS
            if (attempt > 1)
                return exceeded(*budget);
#endif
            return Rejected{503, "no healthy upstream"};
        }
#ifdef FLOWGATE_REDIS
        const auto *provider = model ? &config.providers.at(lease->index()) : nullptr;
        const auto status = budget->reserve(deadline, model, provider);
        if (status == 429) {
            // 仅供应商层明确拒绝时，Lua 保证三层均未扣账。排除共享额度的全部副本。
            // 旧租约在 continue 时中性归还，下一轮重新读取控制端当前允许的健康路由。
            if (!provider || !budget->providerDenied() || attempt >= config.providerAttempts)
                return exceeded(*budget);
            for (std::size_t i = 0; i < config.providers.size(); ++i) {
                if (config.providers[i].id == provider->id)
                    allowed &= ~(uint64_t{1} << i);
            }
            if (!allowed)
                return exceeded(*budget);
            continue;
        }
        if (status == 504)
            return Rejected{504, "request timeout"};
        if (status != 200)
            return Rejected{503, "quota service unavailable"};
        return Admitted{std::make_shared<control::RouteTable::Lease>(std::move(*lease)),
                        std::move(budget)};
#else
        return Admitted{std::make_shared<control::RouteTable::Lease>(std::move(*lease))};
#endif
    }
}
} // namespace flowgate::gateway
