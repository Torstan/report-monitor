#pragma once

#include "accumulator.h"
#include "report_api/status.h"

#include <curl/curl.h>

#include <atomic>
#include <mutex>
#include <vector>

namespace report_api::detail {

struct PendingBatch {
    std::string flush_id;
    std::vector<MetricRow> rows;
};

struct WriteOutcome {
    Status status;
    bool retryable = false;
};

class BatchWriter {
public:
    virtual ~BatchWriter() = default;
    virtual WriteOutcome Write(const PendingBatch& batch) = 0;
    // Safe from another thread during Write or Close. Interrupts future writes as well.
    virtual void Abort() = 0;
    virtual Status Close() = 0;
};

// Keeps libcurl initialized until this user's URL or connection handles are gone.
class CurlRuntime {
public:
    CurlRuntime();
    ~CurlRuntime();
    CurlRuntime(const CurlRuntime&) = delete;
    CurlRuntime& operator=(const CurlRuntime&) = delete;
    CURLcode status() const { return status_; }

private:
    CURLcode status_;
};

Status ValidateEndpoint(const std::string& endpoint);

class CurlHttpWriter final : public BatchWriter {
public:
    CurlHttpWriter(const Config& config, std::string host, std::string env);
    ~CurlHttpWriter() override;
    WriteOutcome Write(const PendingBatch& batch) override;
    void Abort() override;
    Status Close() override;

private:
    CurlRuntime runtime_;
    std::string namespace_, service_, host_, env_;
    CURLM* multi_ = nullptr;
    CURL* easy_ = nullptr;
    curl_slist* headers_ = nullptr;
    // Only Abort races with the sender. Protect wakeup against handle destruction.
    std::mutex close_mu_;
    std::atomic<bool> aborted_{false};
};

}  // namespace report_api::detail
