// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "kudu/util/curl_util.h"

#include <stddef.h>
#include <sys/socket.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "kudu/gutil/strings/substitute.h"
#include "kudu/util/debug/sanitizer_scopes.h"
#include "kudu/util/faststring.h"
#include "kudu/util/monotime.h"
#include "kudu/util/net/sockaddr.h"
#include "kudu/util/net/socket.h"
#include "kudu/util/status.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/threadpool.h"

using std::atomic;
using std::lock_guard;
using std::mutex;
using std::string;
using std::thread;
using std::vector;
using strings::Substitute;

namespace kudu {

namespace {

// Minimal HTTP proxy listening on the loopback interface that answers every
// request with 'response_body' and records the request line of every request
// it receives.
class FakeHttpProxy {
 public:
  explicit FakeHttpProxy(string response_body)
      : response_body_(std::move(response_body)) {}

  ~FakeHttpProxy() {
    if (!serve_thread_.joinable()) {
      return;
    }
    stopped_ = true;
    // Connect to the proxy to unblock Accept() in the serving thread.
    Socket waker;
    WARN_NOT_OK(waker.Init(AF_INET, 0), "failed to create a socket");
    WARN_NOT_OK(waker.Connect(addr_), "failed to connect to the fake proxy");
    serve_thread_.join();
  }

  Status Start() {
    RETURN_NOT_OK(listener_.Init(AF_INET, 0));
    RETURN_NOT_OK(listener_.BindAndListen(Sockaddr::Loopback(AF_INET), 8));
    RETURN_NOT_OK(listener_.GetSocketAddress(&addr_));
    serve_thread_ = thread([this]() { Serve(); });
    return Status::OK();
  }

  string url() const {
    return Substitute("http://$0", addr_.ToString());
  }

  vector<string> request_lines() const {
    lock_guard l(lock_);
    return request_lines_;
  }

 private:
  void Serve() {
    while (!stopped_) {
      Socket conn;
      Sockaddr remote;
      if (!listener_.Accept(&conn, &remote, 0).ok() || stopped_) {
        continue;
      }
      string request;
      uint8_t buf[1024];
      while (request.find("\r\n\r\n") == string::npos) {
        int32_t nread = 0;
        if (!conn.Recv(buf, sizeof(buf), &nread).ok() || nread == 0) {
          break;
        }
        request.append(reinterpret_cast<const char*>(buf), nread);
      }
      {
        lock_guard l(lock_);
        request_lines_.emplace_back(request.substr(0, request.find("\r\n")));
      }
      const string response = Substitute(
          "HTTP/1.1 200 OK\r\nContent-Length: $0\r\nConnection: close\r\n\r\n$1",
          response_body_.size(), response_body_);
      size_t nwritten = 0;
      WARN_NOT_OK(conn.BlockingWrite(reinterpret_cast<const uint8_t*>(response.data()),
                                     response.size(), &nwritten,
                                     MonoTime::Now() + MonoDelta::FromSeconds(10)),
                  "failed to write the fake proxy response");
    }
  }

  const string response_body_;
  Socket listener_;
  Sockaddr addr_;
  atomic<bool> stopped_{false};
  thread serve_thread_;
  mutable mutex lock_;
  vector<string> request_lines_;
};

// The host of this URL is not resolvable, so a request to it only succeeds if
// it goes through a proxy.
constexpr const char* const kUnresolvableUrl = "http://curl-util-test.invalid/path";

} // anonymous namespace

// When using a thread sanitizer, there will be a data race when timeout.
TEST(CurlUtilTest, TestTimeout) {
  debug::ScopedTSANIgnoreReadsAndWrites ignore_tsan;
  EasyCurl curl;
  faststring dst;
  curl.set_timeout(MonoDelta::FromMilliseconds(1));
  Status s = curl.FetchURL("http://not_exist_host:12345", &dst);
  ASSERT_TRUE(s.IsTimedOut());
}

TEST(CurlUtilTest, NonSharedObjectsBetweenThreads) {
  const int kThreadCount = 8;
  std::unique_ptr<ThreadPool> pool;
  ASSERT_OK(ThreadPoolBuilder("curl-util-test")
                .set_min_threads(kThreadCount)
                .set_max_threads(kThreadCount)
                .Build(&pool));

  for (int i = 0; i < kThreadCount; i++) {
    ASSERT_OK(pool->Submit([&]() {
      EasyCurl curl;
    }));
  }

  pool->Shutdown();
}

TEST(CurlUtilTest, ProxyIsUsedWhenNoproxyIsCleared) {
  FakeHttpProxy proxy("proxied response");
  ASSERT_OK(proxy.Start());

  EasyCurl curl;
  curl.set_proxy(proxy.url());
  curl.set_noproxy("");
  faststring dst;
  ASSERT_OK(curl.FetchURL(kUnresolvableUrl, &dst));
  ASSERT_EQ("proxied response", dst.ToString());

  const vector<string> request_lines = proxy.request_lines();
  ASSERT_EQ(1, request_lines.size());
  ASSERT_EQ(Substitute("GET $0 HTTP/1.1", kUnresolvableUrl), request_lines[0]);
}

TEST(CurlUtilTest, ProxyIsBypassedByDefault) {
  FakeHttpProxy proxy("proxied response");
  ASSERT_OK(proxy.Start());

  // The default noproxy setting of "*" bypasses the proxy for all hosts.
  EasyCurl curl;
  curl.set_proxy(proxy.url());
  faststring dst;
  ASSERT_FALSE(curl.FetchURL(kUnresolvableUrl, &dst).ok());
  ASSERT_TRUE(proxy.request_lines().empty());
}

TEST(CurlUtilTest, ProxyIsBypassedForNoproxyHosts) {
  FakeHttpProxy proxy("proxied response");
  ASSERT_OK(proxy.Start());

  {
    EasyCurl curl;
    curl.set_proxy(proxy.url());
    curl.set_noproxy("curl-util-test.invalid");
    faststring dst;
    ASSERT_FALSE(curl.FetchURL(kUnresolvableUrl, &dst).ok());
    ASSERT_TRUE(proxy.request_lines().empty());
  }
  {
    EasyCurl curl;
    curl.set_proxy(proxy.url());
    curl.set_noproxy("other-host.invalid");
    faststring dst;
    ASSERT_OK(curl.FetchURL(kUnresolvableUrl, &dst));
    ASSERT_EQ(1, proxy.request_lines().size());
  }
}

} // namespace kudu
