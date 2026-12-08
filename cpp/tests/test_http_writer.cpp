#include "http_writer.h"
#include "test_support.h"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <future>
#include <string>
#include <thread>

using namespace std::chrono_literals;
using namespace report_api;
using namespace report_api::detail;

namespace {

struct Loopback {
    int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    Config config{"app", "service", {}};

    Loopback() {
        CHECK(listener >= 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        CHECK(bind(listener, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);
        socklen_t size = sizeof(addr);
        CHECK(getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &size) == 0);
        CHECK(listen(listener, 1) == 0);
        config.http = {"http://127.0.0.1:" + std::to_string(ntohs(addr.sin_port)) + "/base/",
                       "test-token", 1s, 5s};
    }
    ~Loopback() { close(listener); }
};

std::string ReadRequest(int fd) {
    std::string request;
    char buf[2048];
    for (;;) {
        const auto n = recv(fd, buf, sizeof(buf), 0);
        CHECK(n > 0);
        request.append(buf, static_cast<size_t>(n));
        const auto headers = request.find("\r\n\r\n");
        if (headers == request.npos) continue;
        const std::string field = "Content-Length: ";
        const auto at = request.find(field);
        CHECK(at < headers);
        const size_t length = std::stoul(request.substr(at + field.size()));
        if (request.size() == headers + 4 + length) return request;
    }
}

PendingBatch Batch() {
    Tags tags{std::string("x\0y", 3), "引号\""};
    return {"stable-token", {{{"latency", tags}, 9007199254740993LL, 2, 0, 13, 15, 17, 21, 1, 1234567890123}}};
}

void StatusAndWireFormat() {
    Loopback server;
    std::thread peer([&] {
        int client = -1;
        for (int code : {200, 200, 400, 401, 408, 429, 500, 200}) {
            if (client < 0) {
                client = accept(server.listener, nullptr, nullptr);
                CHECK(client >= 0);
            }
            const std::string request = ReadRequest(client);
            CHECK(request.find("POST /base/v1/metrics/batches HTTP/1.1\r\n") == 0);
            CHECK(request.find("Authorization: Bearer test-token\r\n") != request.npos);
            CHECK(request.find("Content-Type: application/json\r\n") != request.npos);
            // Check independently specified values. The database test parses all row fields.
            for (auto fragment : {R"("flush_id":"stable-token")", R"("namespace":"app")",
                                  R"("service_name":"service")", R"("host":"worker")",
                                  R"("env":"a\"b\\c\nd")", R"("tags":["x\u0000y","引号\"","","",""])",
                                  R"("sum":9007199254740993)", R"("timestamp_ms_utc":1234567890123)"}) {
                CHECK(request.find(fragment) != request.npos);
            }
            std::string body = code == 200 ? R"({"accepted_rows":1})" : R"({"error":"request failed"})";
            const std::string response = "HTTP/1.1 " + std::to_string(code) +
                " Test\r\n" + (code == 200 ? "" : "Connection: close\r\n") +
                "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n" + body;
            CHECK(send(client, response.data(), response.size(), 0) == static_cast<ssize_t>(response.size()));
            if (code != 200) {
                close(client);
                client = -1;
            }
        }
        char ignored;
        CHECK(recv(client, &ignored, 1, 0) == 0);  // Close releases the pooled connection.
        close(client);
    });
    CurlHttpWriter writer(server.config, "worker", "a\"b\\c\nd");
    for (int code : {200, 200, 400, 401, 408, 429, 500, 200}) {
        const auto reply = writer.Write(Batch());
        CHECK(reply.status.ok() == (code == 200));
        if (code != 200) {
            CHECK(reply.retryable == (code == 408 || code == 429 || code >= 500));
            CHECK(reply.status.message().find(std::to_string(code)) != std::string::npos);
        }
    }
    CHECK_OK(writer.Close());
    peer.join();
}

void MissingResponseBody(int code) {
    Loopback server;
    std::thread peer([&] {
        int client = accept(server.listener, nullptr, nullptr);
        CHECK(client >= 0);
        ReadRequest(client);
        const auto headers = "HTTP/1.1 " + std::to_string(code) + " Test\r\nContent-Length: 100\r\n\r\n";
        CHECK(send(client, headers.data(), headers.size(), 0) == static_cast<ssize_t>(headers.size()));
        if (code == 401) {
            // The SDK can drop a permanent rejection as soon as its headers arrive.
            pollfd event{client, POLLIN, 0};
            CHECK(poll(&event, 1, 500) > 0);
            char byte;
            CHECK(recv(client, &byte, 1, 0) == 0);
        }
        close(client);
    });
    CurlHttpWriter writer(server.config, "host", "test");
    auto outcome = writer.Write(Batch());
    CHECK(outcome.status.ok() == (code == 200));
    CHECK(!outcome.retryable);
    peer.join();
}

void StalledResponse(bool abort) {
    Loopback server;
    std::promise<void> received;
    std::thread peer([&] {
        int client = accept(server.listener, nullptr, nullptr);
        CHECK(client >= 0);
        ReadRequest(client);
        received.set_value();
        char ignored;
        CHECK(recv(client, &ignored, 1, 0) == 0);
        close(client);
    });
    server.config.http.request_timeout = abort ? 30s : 100ms;
    CurlHttpWriter writer(server.config, "host", "test");
    auto pending = std::async(std::launch::async, [&] { return writer.Write(Batch()); });
    CHECK(received.get_future().wait_for(2s) == std::future_status::ready);
    if (abort) writer.Abort();
    CHECK(pending.wait_for(500ms) == std::future_status::ready);
    auto result = pending.get();
    CHECK(result.status.code() == (abort ? StatusCode::kCancelled : StatusCode::kTimeout));
    if (!abort) CHECK(result.retryable);
    CHECK_OK(writer.Close());
    peer.join();
}
}  // namespace

int main() {
    StatusAndWireFormat();
    MissingResponseBody(200);
    MissingResponseBody(401);
    StalledResponse(false);
    StalledResponse(true);
}
