#include "report_api/reporter.h"
#include "test_support.h"

#include <cerrno>
#include <cstdlib>

using namespace std::chrono_literals;
using namespace report_api;

int main() {
    Config config{"ns", "service", {"https://[::1]:18080/prefix/"}};
    std::unique_ptr<Reporter> reporter;
    CHECK_OK(Reporter::Create(config, &reporter));
    CHECK(config.max_active_series == 0);
    CHECK_OK(reporter->Close());

    auto invalid = [](Config input) {
        std::unique_ptr<Reporter> reporter;
        CHECK(Reporter::Create(input, &reporter).code() == StatusCode::kInvalidArgument);
        CHECK(!reporter);
    };
    invalid({});
    for (const char* address : {"", "example.org", "host:0", "host:65536", "a b:9000",
                                "tcp://host:9000", "http://", "http:///host", "https://user@host",
                                "http://host?x=1", "http://host/#section", "http://host:99999", "http://host:0/api",
                                "http://host:", "https://host/invalid%xx"}) {
        auto bad = config;
        bad.http.endpoint = address;
        invalid(bad);
    }
    auto bad = config;
    bad.service_name.clear();
    invalid(bad);
    bad = config;
    bad.max_active_series = -1;
    invalid(bad);
    bad = config;
    bad.max_pending_batches = -1;
    invalid(bad);
    bad = config;
    bad.http.dial_timeout = -1ms;
    invalid(bad);
    bad = config;
    bad.http.request_timeout = -1ms;
    invalid(bad);

    bad = config;
    for (const std::string& token : {std::string("line\rinjection"), std::string("line\ninjection"),
                                     std::string("nul\0injection", 13), std::string("ctrl\x01token"),
                                     std::string("del\x7ftoken")}) {
        bad.http.bearer_token = token;
        invalid(bad);
    }

    CHECK(Reporter::Create(config, nullptr).code() == StatusCode::kInvalidArgument);
    CHECK_OK(Reporter::Create(config, &reporter));
    reporter->Report(-1, "negative");
    CHECK(reporter->Stats().invalid_intervals == 1);
    CHECK(!reporter->Stats().last_insert_success_at);
    CHECK_OK(reporter->Close());
    reporter->Report(-1, "after-close");
    CHECK(reporter->Stats().invalid_intervals == 1);
}
