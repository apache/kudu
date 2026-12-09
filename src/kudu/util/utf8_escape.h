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

#include <string>

namespace kudu {

// Escapes the bytes of 'input' that do not form valid UTF-8 sequences as
// "\\xNN", leaving valid UTF-8 subsequences as-is. Overlong encodings,
// surrogates, and code points above U+10FFFF are treated as invalid. The
// result is valid UTF-8, so rendering arbitrary byte payloads (e.g. process
// stderr) as text cannot corrupt the output. Note that the result is not
// necessarily printable or JSON-safe: control characters, quotes, and
// backslashes pass through unchanged.
std::string EscapeInvalidUtf8(const std::string& input);

} // namespace kudu
