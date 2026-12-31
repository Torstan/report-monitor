#pragma once

#include "observation_ingress.h"
#include "report_api/reporter.h"
#include "sender.h"

namespace report_api::detail {

Status NormalizeConfig(Config& config);
struct RuntimeMetadata { std::string host, env; };
RuntimeMetadata ReadRuntimeMetadata(int (*hostname)(char*, size_t));

using DefaultWaitStep =
    std::function<ObservationIngress::Wake(std::chrono::steady_clock::time_point)>;
using WaitStepOverride = std::function<ObservationIngress::Wake(
    std::chrono::steady_clock::time_point, const DefaultWaitStep&)>;

struct WorkerTiming {
    std::function<int64_t()> now_ms;
    WaitStepOverride wait_step;
    RetryDelay retry_delay;
};

struct ReporterFactory {
    static Status Create(Config config, std::unique_ptr<BatchWriter> writer, WorkerTiming timing,
                         std::unique_ptr<Reporter>* out);
};

}  // namespace report_api::detail
