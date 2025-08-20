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

#include "kudu/util/regex.h"

#include <string>

#include <gtest/gtest.h>

namespace kudu {

TEST(RegexTest, Basic) {
  // Regex is same as Regex<1>: contains a single pattern sub-group.
  Regex everything("(.*)");
  ASSERT_TRUE(everything.Match("Hello"));
  ASSERT_TRUE(everything.Match(""));

  // Regex<> is same as Regex<1>: contains a single pattern sub-group.
  Regex<> non_empty("(.+)");
  ASSERT_TRUE(non_empty.Match("Hello, world!"));
  ASSERT_FALSE(non_empty.Match(""));

  Regex<1> alpha("^([[:alpha:]]+)$");
  ASSERT_TRUE(alpha.Match("MegaTurbo"));
  ASSERT_FALSE(alpha.Match("Non-match because of whole line pattern"));

  Regex<1> beta("([[:alpha:]]+)");
  ASSERT_TRUE(beta.Match("Match is in first word"));
  ASSERT_FALSE(beta.Match("1 2 3"));

  Regex<2> two("([[:digit:]]+) und ([[:alpha:]]+)");
  ASSERT_TRUE(two.Match("100 und one"));
  ASSERT_FALSE(two.Match("1000 und 1"));
  ASSERT_FALSE(two.Match("0"));
  ASSERT_FALSE(two.Match(" und "));
}

TEST(RegexTest, OptionalGroup) {
  Regex<2> opt("([[:digit:]]*)( und [[:alnum:]]+)?");
  {
    Regex<2>::Matches matches;
    ASSERT_EQ(2, matches.size());
    ASSERT_TRUE(opt.Match("100 und 0xfe", &matches));
    ASSERT_EQ("100", matches[0]);
    ASSERT_EQ(" und 0xfe", matches[1]);
  }
  {
    Regex<2>::Matches matches;
    ASSERT_TRUE(opt.Match("5", &matches));
    ASSERT_EQ("5", matches[0]);
    ASSERT_EQ("", matches[1]);
  }
  {
    Regex<2>::Matches matches;
    ASSERT_TRUE(opt.Match(" und 0x5a", &matches));
    ASSERT_EQ("", matches[0]);
    ASSERT_EQ(" und 0x5a", matches[1]);
  }
  {
    Regex<2>::Matches matches;
    ASSERT_TRUE(opt.Match(" und ", &matches));
    ASSERT_EQ("", matches[0]);
    ASSERT_EQ("", matches[1]);
  }
  {
    Regex<2>::Matches matches;
    ASSERT_TRUE(opt.Match("", &matches));
    ASSERT_EQ("", matches[0]);
    ASSERT_EQ("", matches[1]);
  }
}

TEST(RegexTest, PatternGroupNumMismatch) {
  ASSERT_DEATH(({
        Regex need1_but_has2("(.*)(.+)");
      }),
      "the pattern has 2, but must have 1 parenthesized subexpressions");

  ASSERT_DEATH(({
        Regex need1_but_has2_one_is_opt("([[:digit:]]*)([[:alnum:]]+)?");
      }),
      "the pattern has 2, but must have 1 parenthesized subexpressions");

  ASSERT_DEATH(({
        Regex<3> need3_have2("([A-Z]+)([[:digit:]]+)");
      }),
      "the pattern has 2, but must have 3 parenthesized subexpressions");
}

} // namespace kudu
