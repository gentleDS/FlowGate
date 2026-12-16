#pragma once

#include "http/downstream.h"
#include "scheduling/dispatcher.h"
#include <string>

namespace flowgate::gateway {
// 只暴露进程级聚合数据，不按 API Key、任务 ID 或 URL 建立标签。
std::string metricsResponse(const Dispatcher::Stats &stats, const http::PressureStats &pressure);
} // namespace flowgate::gateway
