#pragma once

#include "report_api/status.h"
#include "report_api/types.h"

#include <memory>
#include <string_view>

namespace report_api {
namespace detail { struct ReporterFactory; }

class Reporter {
public:
    static Status Create(const Config& config, std::unique_ptr<Reporter>* out);
    ~Reporter();
    Reporter(const Reporter&) = delete;
    Reporter& operator=(const Reporter&) = delete;
    Reporter(Reporter&&) = delete;
    Reporter& operator=(Reporter&&) = delete;

    void Report(int64_t interval_us, std::string_view metric_name, const Tags& tags = {});
    ReporterStats Stats() const;
    // The first close sets the drain budget. A negative timeout waits indefinitely.
    Status Close(std::chrono::milliseconds timeout = kDefaultTimeout);

private:
    friend struct detail::ReporterFactory;
    struct Impl;
    explicit Reporter(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace report_api
