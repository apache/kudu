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
#include <string>

#include <gtest/gtest.h>

#include "kudu/util/utf8_escape.h"

namespace kudu {

using std::string;

TEST(Utf8EscapeTest, EscapeInvalidUtf8) {
  const string valid = "A\xe4\xb8\xad" "B";
  EXPECT_EQ(valid, EscapeInvalidUtf8(valid));
  EXPECT_EQ("A\\xffB", EscapeInvalidUtf8("A\xff" "B"));
  EXPECT_EQ("A\\xe4", EscapeInvalidUtf8("A\xe4"));
  EXPECT_EQ("\\xed\\xa0\\x80", EscapeInvalidUtf8("\xed\xa0\x80"));
  EXPECT_EQ("", EscapeInvalidUtf8(""));
}

// Test the boundaries of the valid UTF-8 range: code point limits, overlong
// encodings, and the handling of truncated sequences and valid-but-special
// bytes like NUL, DEL, continuation bytes and backslash.
TEST(Utf8EscapeTest, EscapeInvalidUtf8Boundaries) {
  // Plain ASCII strings of various lengths pass through unchanged.
  EXPECT_EQ("a", EscapeInvalidUtf8("a"));
  EXPECT_EQ("ab", EscapeInvalidUtf8("ab"));
  EXPECT_EQ("abc", EscapeInvalidUtf8("abc"));
  EXPECT_EQ("abcd", EscapeInvalidUtf8("abcd"));
  // A valid 4-byte sequence passes through unchanged (U+1F600).
  const string emoji = "\xf0\x9f\x98\x80";
  EXPECT_EQ(emoji, EscapeInvalidUtf8(emoji));
  // U+10FFFF is the highest valid code point.
  const string max_code_point = "\xf4\x8f\xbf\xbf";
  EXPECT_EQ(max_code_point, EscapeInvalidUtf8(max_code_point));
  // One past U+10FFFF is invalid.
  EXPECT_EQ("\\xf4\\x90\\x80\\x80", EscapeInvalidUtf8("\xf4\x90\x80\x80"));
  // Overlong encodings of ASCII and 2-byte code points are invalid.
  EXPECT_EQ("\\xc0\\x80", EscapeInvalidUtf8("\xc0\x80"));
  EXPECT_EQ("\\xe0\\x80\\x80", EscapeInvalidUtf8("\xe0\x80\x80"));
  // Lead bytes of 0xf5 and above are invalid.
  EXPECT_EQ("\\xf5\\x80\\x80\\x80\\x80", EscapeInvalidUtf8("\xf5\x80\x80\x80\x80"));
  // A lone continuation byte is invalid.
  EXPECT_EQ("\\x80", EscapeInvalidUtf8("\x80"));
  // A truncated sequence followed by valid ASCII escapes only the broken
  // sequence bytes.
  EXPECT_EQ("\\xe4\\xb8A", EscapeInvalidUtf8("\xe4\xb8" "A"));
  // Embedded NULs, DEL (0x7f) and backslashes are valid UTF-8 (ASCII range)
  // and pass through.
  const string nul_and_backslash = string("a\0b\\c", 5);
  EXPECT_EQ(nul_and_backslash, EscapeInvalidUtf8(nul_and_backslash));
  EXPECT_EQ(string(1, '\x7f'), EscapeInvalidUtf8(string(1, '\x7f')));
  // A lone lead byte 0xff is invalid.
  EXPECT_EQ("\\xff", EscapeInvalidUtf8("\xff"));
  // Truncated sequences of different lengths, concatenated: each is escaped
  // byte-by-byte.
  EXPECT_EQ("\\xe4\\xb8\\xf0\\x9f", EscapeInvalidUtf8("\xe4\xb8\xf0\x9f"));
  // Valid sequences of different encoding lengths, concatenated, pass
  // through unchanged: "中" (3 bytes) + "😀" (4 bytes).
  const string valid_concat = "\xe4\xb8\xad" "\xf0\x9f\x98\x80";
  EXPECT_EQ(valid_concat, EscapeInvalidUtf8(valid_concat));
  // A valid sequence followed by a truncated one and then another valid
  // one: only the truncated middle is escaped.
  EXPECT_EQ("\xe4\xb8\xad" "\\xe4\\xb8" "\xf0\x9f\x98\x80",
            EscapeInvalidUtf8("\xe4\xb8\xad" "\xe4\xb8" "\xf0\x9f\x98\x80"));
}

} // namespace kudu
