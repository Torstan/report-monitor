#pragma once

#include <cstdio>
#include <cstdlib>

#define CHECK(condition) do { \
    if (!(condition)) { \
        std::fprintf(stderr, "%s:%d: failed: %s\n", __FILE__, __LINE__, #condition); \
        std::abort(); \
    } \
} while (false)

#define CHECK_OK(expression) do { \
    const auto test_status = (expression); \
    if (!test_status.ok()) { \
        std::fprintf(stderr, "%s:%d: %s: %s\n", __FILE__, __LINE__, #expression, \
                     test_status.message().c_str()); \
        std::abort(); \
    } \
} while (false)
