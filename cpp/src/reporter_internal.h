#pragma once

#include "report_api/reporter.h"
#include "sender.h"

namespace report_api::detail {

Status NormalizeConfig(Config& config);
struct RuntimeMetadata { std::string host, env; };
RuntimeMetadata ReadRuntimeMetadata(int (*hostname)(char*, size_t));

using WaitForStop = std::function<bool(std::chrono::milliseconds)>;
struct WorkerTiming {
    std::function<int64_t()> now_ms;
    std::function<bool(std::chrono::milliseconds, const WaitForStop&)> rotation_wait;
    RetryDelay retry_delay;
};

struct ReporterFactory {
    static Status Create(Config config, std::unique_ptr<BatchWriter> writer, WorkerTiming timing,
                         std::unique_ptr<Reporter>* out);
};

}  // namespace report_api::detail
