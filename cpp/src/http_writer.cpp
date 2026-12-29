#include "http_writer.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdlib>
#include <pthread.h>
#include <climits>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace report_api::detail {
namespace {

// Static-duration reporters may be destroyed after the process exit handler.
// Trivially initialized POSIX storage remains available to their last release.
pthread_mutex_t runtime_mutex = PTHREAD_MUTEX_INITIALIZER;
size_t runtime_users = 0;
bool exit_handler_registered = false;

void ReleaseRuntime() {
    pthread_mutex_lock(&runtime_mutex);
    if (--runtime_users == 0) curl_global_cleanup();
    pthread_mutex_unlock(&runtime_mutex);
}

void AppendInt(std::string& out, int64_t value) {
    char buf[24];
    const auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), value);
    if (ec == std::errc{}) out.append(buf, static_cast<size_t>(ptr - buf));
}

void Quoted(std::string& out, std::string_view value) {
    constexpr char hex[] = "0123456789abcdef";
    out += '"';
    for (unsigned char ch : value) {
        switch (ch) {
        case '"': out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\b': out += "\\b"; break;
        case '\f': out += "\\f"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:
            if (ch < 0x20) {
                out += "\\u00";
                out += hex[ch >> 4];
                out += hex[ch & 15];
            } else {
                out += static_cast<char>(ch);
            }
        }
    }
    out += '"';
}

std::string Encode(const PendingBatch& batch, const std::string& ns, const std::string& service,
                   const std::string& host, const std::string& env) {
    constexpr size_t kEnvelopeBytes = 77;  // JSON with empty metadata strings and an empty rows array.
    constexpr size_t kEstimatedRowBytes = 256;
    std::string body;
    body.reserve(kEnvelopeBytes + batch.flush_id.size() + ns.size() + service.size() +
                 host.size() + env.size() + batch.rows.size() * kEstimatedRowBytes);
    body += R"({"flush_id":)";
    Quoted(body, batch.flush_id);
    body += R"(,"namespace":)"; Quoted(body, ns);
    body += R"(,"service_name":)"; Quoted(body, service);
    body += R"(,"host":)"; Quoted(body, host);
    body += R"(,"env":)"; Quoted(body, env);
    body += R"(,"rows":[)";
    for (const auto& row : batch.rows) {
        if (&row != batch.rows.data()) body += ',';
        body += R"({"metric_name":)"; Quoted(body, row.key.metric_name);
        body += R"(,"tags":[)";
        for (size_t i = 0; i < row.key.tags.size(); ++i) {
            if (i) body += ',';
            Quoted(body, row.key.tags[i]);
        }
        body += R"(],"sum":)"; AppendInt(body, row.sum);
        body += R"(,"count":)"; AppendInt(body, row.count);
        body += R"(,"min":)"; AppendInt(body, row.min);
        body += R"(,"p50":)"; AppendInt(body, row.p50);
        body += R"(,"p99":)"; AppendInt(body, row.p99);
        body += R"(,"p995":)"; AppendInt(body, row.p995);
        body += R"(,"max":)"; AppendInt(body, row.max);
        body += R"(,"histogram_overflow_count":)"; AppendInt(body, row.histogram_overflow_count);
        body += R"(,"timestamp_ms_utc":)"; AppendInt(body, row.timestamp_ms_utc);
        body += '}';
    }
    body += "]}";
    return body;
}

struct ResponseHeaders {
    CURL* easy;
    long status = 0;
};

size_t ReceiveHeader(char* data, size_t size, size_t count, void* userdata) {
    const size_t length = size * count;
    const std::string_view line(data, length);
    if (line == "\r\n" || line == "\n") {
        auto& response = *static_cast<ResponseHeaders*>(userdata);
        long code = 0;
        if (curl_easy_getinfo(response.easy, CURLINFO_RESPONSE_CODE, &code) == CURLE_OK && code >= 200) {
            response.status = code;
            // Error bodies carry no delivery state and can stall the next queued batch.
            if (code != 200) return 0;
        }
    }
    return length;
}

size_t DiscardBody(char*, size_t size, size_t count, void*) {
    return size * count;
}

WriteOutcome TransferError(CURLcode error) {
    return {{error == CURLE_OPERATION_TIMEDOUT ? StatusCode::kTimeout : StatusCode::kIoError,
             curl_easy_strerror(error)}, true};
}

}  // namespace

CurlRuntime::CurlRuntime() {
    pthread_mutex_lock(&runtime_mutex);
    status_ = runtime_users == 0 ? curl_global_init(CURL_GLOBAL_DEFAULT) : CURLE_OK;
    // Retain one reference between reporters. Legacy libcurl only permits
    // global startup/teardown while the process is single-threaded.
    if (status_ == CURLE_OK && !exit_handler_registered) {
        if (std::atexit(ReleaseRuntime) == 0) {
            ++runtime_users;
            exit_handler_registered = true;
        } else {
            curl_global_cleanup();
            status_ = CURLE_FAILED_INIT;
        }
    }
    if (status_ == CURLE_OK) ++runtime_users;
    pthread_mutex_unlock(&runtime_mutex);
}

CurlRuntime::~CurlRuntime() {
    if (status_ == CURLE_OK) ReleaseRuntime();
}

Status ValidateEndpoint(const std::string& endpoint) {
    const Status invalid{StatusCode::kInvalidArgument, "HTTP endpoint must be an absolute HTTP(S) base URL"};
    const size_t start = curl_strnequal(endpoint.c_str(), "http://", 7) ? 7 :
                         curl_strnequal(endpoint.c_str(), "https://", 8) ? 8 : 0;
    const auto authority = std::string_view(endpoint).substr(start, endpoint.find('/', start) - start);
    if (!start || authority.empty() || authority.back() == ':' || endpoint.find_first_of("?#\\") != endpoint.npos ||
        std::any_of(endpoint.begin(), endpoint.end(), [](unsigned char c) { return c <= ' ' || c == 0x7f; }))
        return invalid;
    for (size_t i = endpoint.find('%'); i != endpoint.npos; i = endpoint.find('%', i + 3)) {
        if (i + 2 >= endpoint.size() || !std::isxdigit(static_cast<unsigned char>(endpoint[i + 1])) ||
            !std::isxdigit(static_cast<unsigned char>(endpoint[i + 2]))) return invalid;
    }

    const CurlRuntime runtime;
    if (runtime.status() != CURLE_OK) return {StatusCode::kInternal, "cannot initialize libcurl"};
    std::unique_ptr<CURLU, decltype(&curl_url_cleanup)> url(curl_url(), curl_url_cleanup);
    if (!url) return {StatusCode::kInternal, "cannot allocate URL handle"};
    if (curl_url_set(url.get(), CURLUPART_URL, endpoint.c_str(), CURLU_DISALLOW_USER) != CURLUE_OK) return invalid;
    char* port = nullptr;
    if (curl_url_get(url.get(), CURLUPART_PORT, &port, CURLU_DEFAULT_PORT) != CURLUE_OK) return invalid;
    const bool valid_port = std::string_view(port) != "0";
    curl_free(port);
    if (!valid_port) return invalid;
    return {};
}

CurlHttpWriter::CurlHttpWriter(const Config& config, std::string host, std::string env)
    : namespace_(config.namespace_name), service_(config.service_name), host_(std::move(host)), env_(std::move(env)) {
    if (runtime_.status() != CURLE_OK) throw std::runtime_error("cannot initialize libcurl");
    try {
        multi_ = curl_multi_init();
        easy_ = curl_easy_init();
        if (!multi_ || !easy_) throw std::bad_alloc();
        auto add_header = [&](const char* value) {
            auto* next = curl_slist_append(headers_, value);
            if (!next) throw std::bad_alloc();
            headers_ = next;
        };
        add_header("Content-Type: application/json");
        if (!config.http.bearer_token.empty()) add_header(("Authorization: Bearer " + config.http.bearer_token).c_str());
        auto set = [&](CURLoption key, auto value) {
            auto error = curl_easy_setopt(easy_, key, value);
            if (error != CURLE_OK) throw std::runtime_error(curl_easy_strerror(error));
        };
        auto url = config.http.endpoint;
        url.erase(url.find_last_not_of('/') + 1);
        url += "/v1/metrics/batches";
        set(CURLOPT_URL, url.c_str());
        set(CURLOPT_HTTPHEADER, headers_);
        set(CURLOPT_NOSIGNAL, 1L);
        set(CURLOPT_POST, 1L);
        set(CURLOPT_CONNECTTIMEOUT_MS, static_cast<long>(config.http.dial_timeout.count()));
        set(CURLOPT_TIMEOUT_MS, static_cast<long>(config.http.request_timeout.count()));
        set(CURLOPT_SSLVERSION, static_cast<long>(CURL_SSLVERSION_TLSv1_2));
        set(CURLOPT_SUPPRESS_CONNECT_HEADERS, 1L);
        set(CURLOPT_HEADERFUNCTION, static_cast<curl_write_callback>(ReceiveHeader));
        set(CURLOPT_WRITEFUNCTION, static_cast<curl_write_callback>(DiscardBody));
    } catch (...) {
        Close();
        throw;
    }
}

CurlHttpWriter::~CurlHttpWriter() { Close(); }

WriteOutcome CurlHttpWriter::Write(const PendingBatch& batch) {
    if (aborted_.load()) return {{StatusCode::kCancelled, "delivery cancelled"}, false};
    const auto body = Encode(batch, namespace_, service_, host_, env_);
    ResponseHeaders response{easy_};
    auto error = curl_easy_setopt(easy_, CURLOPT_HEADERDATA, &response);
    if (error == CURLE_OK)
        error = curl_easy_setopt(easy_, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(body.size()));
    if (error == CURLE_OK) error = curl_easy_setopt(easy_, CURLOPT_POSTFIELDS, body.data());
    if (error != CURLE_OK) return TransferError(error);
    auto multi_error = curl_multi_add_handle(multi_, easy_);
    if (multi_error != CURLM_OK) return {{StatusCode::kIoError, curl_multi_strerror(multi_error)}, true};

    int running = 0;
    while (!aborted_.load()) {
        multi_error = curl_multi_perform(multi_, &running);
        if (multi_error != CURLM_OK || !running) break;
        // libcurl shortens the poll for its own deadlines. Abort wakes it across threads.
        multi_error = curl_multi_poll(multi_, nullptr, 0, INT_MAX, nullptr);
        if (multi_error != CURLM_OK) break;
    }
    int remaining = 0;
    auto* message = curl_multi_info_read(multi_, &remaining);
    const auto result = message && message->msg == CURLMSG_DONE ? message->data.result : CURLE_RECV_ERROR;
    auto removed = curl_multi_remove_handle(multi_, easy_);
    // Completed final headers acknowledge or reject the batch even if its
    // informational response body is cut short. Interim and proxy replies do not.
    if (response.status == 200) return {};
    if (response.status) {
        const bool retryable = response.status == 408 || response.status == 429 ||
                               (response.status >= 500 && response.status < 600);
        return {{StatusCode::kProtocolError, "HTTP " + std::to_string(response.status)}, retryable};
    }
    if (aborted_.load()) return {{StatusCode::kCancelled, "delivery cancelled"}, false};
    if (multi_error == CURLM_OK) multi_error = removed;
    if (multi_error != CURLM_OK) return {{StatusCode::kIoError, curl_multi_strerror(multi_error)}, true};
    if (result != CURLE_OK) return TransferError(result);
    return {{StatusCode::kProtocolError, "incomplete HTTP response headers"}, true};
}

void CurlHttpWriter::Abort() {
    aborted_.store(true);
    std::lock_guard lock(close_mu_);
    if (multi_) curl_multi_wakeup(multi_);
}

Status CurlHttpWriter::Close() {
    std::lock_guard lock(close_mu_);
    if (easy_) curl_easy_cleanup(easy_);
    auto result = multi_ ? curl_multi_cleanup(multi_) : CURLM_OK;
    curl_slist_free_all(headers_);
    easy_ = nullptr;
    multi_ = nullptr;
    headers_ = nullptr;
    if (result != CURLM_OK) return {StatusCode::kIoError, curl_multi_strerror(result)};
    return {};
}

}  // namespace report_api::detail
