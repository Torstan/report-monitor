#pragma once

#include <string>
#include <utility>

namespace report_api {

enum class StatusCode {
    kOk, kInvalidArgument, kTimeout, kCancelled, kIoError, kProtocolError, kInternal
};

class Status {
public:
    Status() = default;
    Status(StatusCode code, std::string message) : code_(code), message_(std::move(message)) {}
    static Status Ok() { return {}; }

    bool ok() const { return code_ == StatusCode::kOk; }
    StatusCode code() const { return code_; }
    const std::string& message() const { return message_; }

    // Keep the first failure code and include subsequent cleanup failures.
    void Append(const Status& other) {
        if (other.ok()) return;
        if (ok()) *this = other;
        else message_ += "\n" + other.message_;
    }

private:
    StatusCode code_ = StatusCode::kOk;
    std::string message_;
};

}  // namespace report_api
