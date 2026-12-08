// This target compiles the SDK writer with only its two global libcurl calls
// redirected here. The handles and both forwarded lifecycle calls use real libcurl.
#undef curl_global_init
#undef curl_global_cleanup

#include "report_api/reporter.h"
#include "test_support.h"

#include <curl/curl.h>
#include <atomic>
#include <thread>
#include <vector>

namespace {
std::atomic<int> references{0};

struct AfterReporters {
    ~AfterReporters() { CHECK(references.load() == 0); }
} final_check;

struct StaticOwner {
    std::unique_ptr<report_api::Reporter> reporter;
    ~StaticOwner() {
        CHECK(references.load() > 0);
        CHECK_OK(reporter->Close());
    }
} owner;
}  // namespace

extern "C" CURLcode test_curl_global_init(long flags) {
    const auto status = curl_global_init(flags);
    if (status == CURLE_OK) ++references;
    return status;
}

extern "C" void test_curl_global_cleanup() {
    CHECK(references.fetch_sub(1) > 0);
    curl_global_cleanup();
}

int main() {
    const report_api::Config config{"ns", "service", {"http://127.0.0.1:1"}};
    CHECK_OK(report_api::Reporter::Create(config, &owner.reporter));
    std::vector<std::thread> threads;
    for (int i = 0; i < 4; ++i) {
        threads.emplace_back([&] {
            std::unique_ptr<report_api::Reporter> reporter;
            CHECK_OK(report_api::Reporter::Create(config, &reporter));
            CHECK_OK(reporter->Close());
            CHECK_OK(reporter->Close());
        });
    }
    for (auto& thread : threads) thread.join();
}
