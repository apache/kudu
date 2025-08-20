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
#pragma once

#include <regex.h>

#include <array>
#include <cstddef>
#include <string>

#include <glog/logging.h>

#include "kudu/gutil/macros.h"

namespace kudu {

// Wrapper around regex_t to get the regex matches from a string. This class
// template is parameterized by the number of matching groups in the pattern.
template<size_t MATCH_NUM = 1>
class Regex final {
 public:
  // A handy typedef for the match results returned by the Match() method.
  typedef std::array<std::string, MATCH_NUM> Matches;

  // Construct an object for the given pattern with 'MATCH_NUM' groups.
  explicit Regex(const char* pattern) {
    CHECK_EQ(0, regcomp(&re_, pattern, REG_EXTENDED))
        << "failed to compile regex for pattern '" << pattern << "'";
    CHECK_EQ(MATCH_NUM, re_.re_nsub)
        << "the pattern has " << re_.re_nsub << ", but must have " << MATCH_NUM
        << " parenthesized subexpressions";
  }

  ~Regex() {
    regfree(&re_);
  }

  // Return 'true' if the given string matches the pattern, 'false' otherwise.
  // If returning true, populate the provided non-null 'matches' out parameter
  // with sub-expression matching details. The 'matches' out parameter can be
  // 'nullptr' if match/non-match outcome is the only important result,
  // and the matching details aren't needed.
  bool Match(const std::string& in, Matches* matches = nullptr) const {
    regmatch_t reg_match[MATCH_NUM + 1];
    if (regexec(&re_, in.c_str(), MATCH_NUM + 1, reg_match, 0) != 0) {
      return false;
    }

    // Provide pattern matching details, if necessary.
    if (matches) {
      for (size_t i = 1; i < MATCH_NUM + 1; ++i) {
        if (reg_match[i].rm_so == -1) {
          // An empty string for each optional regex component.
          (*matches)[i - 1] = "";
        } else {
          (*matches)[i - 1] = in.substr(
              reg_match[i].rm_so, reg_match[i].rm_eo - reg_match[i].rm_so);
        }
      }
    }
    return true;
  }

 private:
  regex_t re_;

  DISALLOW_COPY_AND_ASSIGN(Regex);
};

} // namespace kudu

