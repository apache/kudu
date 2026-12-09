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
#include "kudu/util/utf8_escape.h"

#include <cstddef>
#include <string>

namespace kudu {

using std::string;

string EscapeInvalidUtf8(const string& input) {
  constexpr char kHex[] = "0123456789abcdef";
  string result;
  // Reserve the most pessimistic estimate: every byte escaped as "\\xNN".
  result.reserve(input.size() * 4);
  for (size_t i = 0; i < input.size();) {
    const auto lead = static_cast<unsigned char>(input[i]);
    size_t length = 0;
    if (lead < 0x80) {
      length = 1;
    } else if (lead >= 0xc2 && lead <= 0xdf) {
      length = 2;
    } else if (lead >= 0xe0 && lead <= 0xef) {
      length = 3;
    } else if (lead >= 0xf0 && lead <= 0xf4) {
      length = 4;
    }
    bool valid = length > 0 && length <= input.size() - i;
    for (size_t j = 1; valid && j < length; ++j) {
      const auto byte = static_cast<unsigned char>(input[i + j]);
      valid = byte >= 0x80 && byte <= 0xbf;
      // Reject overlong sequences, surrogates and code points above U+10FFFF.
      if (j == 1) {
        valid = valid && (lead != 0xe0 || byte >= 0xa0) && (lead != 0xed || byte < 0xa0) &&
            (lead != 0xf0 || byte >= 0x90) && (lead != 0xf4 || byte < 0x90);
      }
    }
    if (valid) {
      result.append(input, i, length);
      i += length;
    } else {
      result.append("\\x");
      result.push_back(kHex[lead >> 4]);
      result.push_back(kHex[lead & 0x0f]);
      ++i;
    }
  }
  return result;
}

} // namespace kudu
