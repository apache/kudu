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

#if !defined(__APPLE__)
#include <linux/falloc.h>
#endif  // !defined(__APPLE__)
// Copied from falloc.h. Useful for older kernels that lack support for
// hole punching; fallocate(2) will return EOPNOTSUPP.
#ifndef FALLOC_FL_KEEP_SIZE
#define FALLOC_FL_KEEP_SIZE 0x01 /* default is extend size */
#endif
#ifndef FALLOC_FL_PUNCH_HOLE
#define FALLOC_FL_PUNCH_HOLE  0x02 /* de-allocates range */
#endif

#include "kudu/util/env.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
// IWYU pragma: no_include <bits/struct_stat.h>

#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <ostream>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gflags/gflags_declare.h>
#include <glog/logging.h>
#include <glog/stl_logging.h> // IWYU pragma: keep
#include <gtest/gtest.h>

#include "kudu/gutil/macros.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/port.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/strings/human_readable.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/gutil/strings/util.h"
#include "kudu/util/array_view.h" // IWYU pragma: keep
#include "kudu/util/env_util.h"
#include "kudu/util/errno.h"
#include "kudu/util/faststring.h"
#include "kudu/util/monotime.h"
#include "kudu/util/path_util.h"
#include "kudu/util/random.h"
#include "kudu/util/random_util.h"
#include "kudu/util/scoped_cleanup.h"
#include "kudu/util/slice.h"
#include "kudu/util/status.h"
#include "kudu/util/stopwatch.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/test_util.h"
#include "kudu/util/trace.h"
#include "kudu/util/trace_metrics.h"

DECLARE_bool(encrypt_data_at_rest);
DECLARE_bool(env_use_fsync);
DECLARE_bool(crash_on_eio);
DECLARE_bool(never_fsync);
DECLARE_double(env_inject_eio);
DECLARE_int32(env_inject_short_read_bytes);
DECLARE_int32(env_inject_short_write_bytes);
DECLARE_int32(encryption_key_length);
DECLARE_string(env_inject_eio_globs);

namespace kudu {

using std::pair;
using std::shared_ptr;
using std::string;
using std::thread;
using std::tuple;
using std::unique_ptr;
using std::unordered_set;
using std::vector;
using strings::Substitute;

static const uint64_t kOneMb = 1024 * 1024;
static const uint64_t kTwoMb = 2 * kOneMb;

extern const char* const TC_FDATASYNC;
extern const char* const TC_FSYNC;
extern const char* const TC_SYNC_FILE_RANGE;

class TestEnv : public KuduTest {
 public:
  void SetUp() override {
    KuduTest::SetUp();
    CheckFallocateSupport();
  }

  // Verify that fallocate() is supported in the test directory.
  // Some local file systems like ext3 do not support it, and we don't
  // want to fail tests on those systems.
  //
  // Sets fallocate_supported_ based on the result.
  void CheckFallocateSupport() {
    static bool checked = false;
    if (checked) return;

#if defined(__linux__)
    int fd;
    RETRY_ON_EINTR(fd, creat(GetTestPath("check-fallocate").c_str(), S_IWUSR));
    CHECK_ERR(fd);
    int err;
    RETRY_ON_EINTR(err, fallocate(fd, 0, 0, 4096));
    if (err != 0) {
      PCHECK(errno == ENOTSUP);
    } else {
      fallocate_supported_ = true;

      RETRY_ON_EINTR(err, fallocate(fd, FALLOC_FL_KEEP_SIZE | FALLOC_FL_PUNCH_HOLE,
                                    1024, 1024));
      if (err != 0) {
        PCHECK(errno == ENOTSUP);
      } else {
        fallocate_punch_hole_supported_ = true;
      }
    }

    if (PREDICT_FALSE(close(fd) != 0)) {
      const int err = errno;
      LOG(WARNING) << Substitute("error closing fd $0: $1", fd, ErrnoToString(err));
    }
#endif

    checked = true;
  }

 protected:

  void VerifyTestData(const Slice& read_data, size_t offset) {
    for (int i = 0; i < read_data.size(); i++) {
      size_t file_offset = offset + i;
      ASSERT_EQ((file_offset * 31) & 0xff, read_data[i]) << "failed at " << i;
    }
  }

  void MakeVectors(int num_slices, int slice_size, int num_iterations,
                   unique_ptr<faststring[]>* data, vector<vector<Slice > >* vec) {
    data->reset(new faststring[num_iterations * num_slices]);
    vec->resize(num_iterations);

    int data_idx = 0;
    int byte_idx = 0;
    for (int vec_idx = 0; vec_idx < num_iterations; vec_idx++) {
      vector<Slice>& iter_vec = vec->at(vec_idx);
      iter_vec.resize(num_slices);
      for (int i = 0; i < num_slices; i++) {
        (*data)[data_idx].resize(slice_size);
        for (int j = 0; j < slice_size; j++) {
          (*data)[data_idx][j] = (byte_idx * 31) & 0xff;
          ++byte_idx;
        }
        iter_vec[i]= Slice((*data)[data_idx]);
        ++data_idx;
      }
    }
  }

  void ReadAndVerifyTestData(RandomAccessFile* raf, size_t offset, size_t n) {
    unique_ptr<uint8_t[]> scratch(new uint8_t[n]);
    Slice s(scratch.get(), n);
    ASSERT_OK(raf->Read(offset, s));
    NO_FATALS(VerifyTestData(s, offset));
  }

  void TestAppendV(size_t num_slices, size_t slice_size, size_t iterations,
                   bool fast, bool pre_allocate,
                   const WritableFileOptions &opts) {
    const string kTestPath = GetTestPath("test_env_appendvec_read_append");
    shared_ptr<WritableFile> file;
    ASSERT_OK(env_util::OpenFileForWrite(opts, env_, kTestPath, &file));

    if (pre_allocate) {
      ASSERT_OK(file->PreAllocate(num_slices * slice_size * iterations));
      ASSERT_OK(file->Sync());
    }

    unique_ptr<faststring[]> data;
    vector<vector<Slice> > input;

    MakeVectors(num_slices, slice_size, iterations, &data, &input);

    // Force short writes to half the slice length.
    FLAGS_env_inject_short_write_bytes = slice_size / 2;

    shared_ptr<RandomAccessFile> raf;

    if (!fast) {
      ASSERT_OK(env_util::OpenFileForRandom(env_, kTestPath, &raf));
    }

    srand(123);

    const string test_descr = Substitute(
        "appending a vector of slices(number of slices=$0,size of slice=$1 b) $2 times",
        num_slices, slice_size, iterations);
    LOG_TIMING(INFO, test_descr)  {
      for (int i = 0; i < iterations; i++) {
        if (fast || random() % 2) {
          ASSERT_OK(file->AppendV(input[i]));
        } else {
          for (const Slice& slice : input[i]) {
            ASSERT_OK(file->Append(slice));
          }
        }
        if (!fast) {
          // Verify as write. Note: this requires that file is pre-allocated, otherwise
          // the Read() fails with EINVAL.
          NO_FATALS(ReadAndVerifyTestData(raf.get(), num_slices * slice_size * i,
                                          num_slices * slice_size));
        }
      }
    }

    // Verify the entire file
    ASSERT_OK(file->Close());

    if (fast) {
      ASSERT_OK(env_util::OpenFileForRandom(env_, kTestPath, &raf));
    }
    for (int i = 0; i < iterations; i++) {
      NO_FATALS(ReadAndVerifyTestData(raf.get(), num_slices * slice_size * i,
                                      num_slices * slice_size));
    }
  }

  static bool fallocate_supported_;
  static bool fallocate_punch_hole_supported_;
};

bool TestEnv::fallocate_supported_ = false;
bool TestEnv::fallocate_punch_hole_supported_ = false;

TEST_F(TestEnv, TestPreallocate) {
  if (!fallocate_supported_) {
    GTEST_SKIP() << "fallocate not supported, skipping test";
  }
  LOG(INFO) << "Testing PreAllocate()";
  string test_path = GetTestPath("test_env_wf");
  shared_ptr<WritableFile> file;
  ASSERT_OK(env_util::OpenFileForWrite(env_, test_path, &file));

  // pre-allocate 1 MB
  ASSERT_OK(file->PreAllocate(kOneMb));
  ASSERT_OK(file->Sync());

  // the writable file size should report 0
  ASSERT_EQ(0, file->Size());
  // but the real size of the file on disk should report 1MB
  uint64_t size;
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(kOneMb, size);

  // write 1 MB
  uint8_t scratch[kOneMb];
  Slice slice(scratch, kOneMb);
  ASSERT_OK(file->Append(slice));
  ASSERT_OK(file->Sync());

  // the writable file size should now report 1 MB
  ASSERT_EQ(kOneMb, file->Size());
  ASSERT_OK(file->Close());
  // and the real size for the file on disk should match only the
  // written size
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(kOneMb, size);
}

// To test consecutive pre-allocations we need higher pre-allocations since the
// mmapped regions grow in size until 2MBs (so smaller pre-allocations will easily
// be smaller than the mmapped regions size).
TEST_F(TestEnv, TestConsecutivePreallocate) {
  if (!fallocate_supported_) {
    GTEST_SKIP() << "fallocate not supported, skipping test";
  }
  LOG(INFO) << "Testing consecutive PreAllocate()";
  string test_path = GetTestPath("test_env_wf");
  shared_ptr<WritableFile> file;
  ASSERT_OK(env_util::OpenFileForWrite(env_, test_path, &file));

  // pre-allocate 64 MB
  ASSERT_OK(file->PreAllocate(64 * kOneMb));
  ASSERT_OK(file->Sync());

  // the writable file size should report 0
  ASSERT_EQ(0, file->Size());
  // but the real size of the file on disk should report 64 MBs
  uint64_t size;
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(64 * kOneMb, size);

  // write 1 MB
  uint8_t scratch[kOneMb];
  Slice slice(scratch, kOneMb);
  ASSERT_OK(file->Append(slice));
  ASSERT_OK(file->Sync());

  // the writable file size should now report 1 MB
  ASSERT_EQ(file->Size(), kOneMb);
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(64 * kOneMb, size);

  // pre-allocate 64 additional MBs
  ASSERT_OK(file->PreAllocate(64 * kOneMb));
  ASSERT_OK(file->Sync());

  // the writable file size should now report 1 MB
  ASSERT_EQ(kOneMb, file->Size());
  // while the real file size should report 128 MB's
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(128 * kOneMb, size);

  // write another MB
  ASSERT_OK(file->Append(slice));
  ASSERT_OK(file->Sync());

  // the writable file size should now report 2 MB
  ASSERT_EQ(2 * kOneMb, file->Size());
  // while the real file size should reamin at 128 MBs
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(128 * kOneMb, size);

  // close the file (which ftruncates it to the real size)
  ASSERT_OK(file->Close());
  // and the real size for the file on disk should match only the written size
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(2* kOneMb, size);

}

TEST_F(TestEnv, TestHolePunch) {
  if (!fallocate_punch_hole_supported_) {
    GTEST_SKIP() << "hole punching not supported, skipping test";
  }
  string test_path = GetTestPath("test_env_wf");
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(test_path, &file));

  // Write 1 MB. The size and size-on-disk both agree.
  uint8_t scratch[kOneMb];
  Slice slice(scratch, kOneMb);
  ASSERT_OK(file->Write(0, slice));
  ASSERT_OK(file->Sync());
  uint64_t sz;
  ASSERT_OK(file->Size(&sz));
  ASSERT_EQ(kOneMb, sz);
  uint64_t size_on_disk;
  ASSERT_OK(env_->GetFileSizeOnDisk(test_path, &size_on_disk));
  // Some kernels and filesystems (e.g. Centos 6.6 with XFS) aggressively
  // preallocate file disk space when writing to files, so the disk space may be
  // greater than 1MiB.
  ASSERT_LE(kOneMb, size_on_disk);

  // Punch some data out at byte marker 4096. Now the two sizes diverge.
  uint64_t punch_amount = 4096 * 4;
  uint64_t new_size_on_disk;
  ASSERT_OK(file->PunchHole(4096, punch_amount));
  ASSERT_OK(file->Size(&sz));
  ASSERT_EQ(kOneMb, sz);
  ASSERT_OK(env_->GetFileSizeOnDisk(test_path, &new_size_on_disk));
  ASSERT_EQ(size_on_disk - punch_amount, new_size_on_disk);
}

TEST_F(TestEnv, TestHolePunchBenchmark) {
  const int kFileSize = 1 * 1024 * 1024 * 1024;
  const int kHoleSize = 10 * kOneMb;
  const int kNumRuns = 1000;
  if (!fallocate_punch_hole_supported_) {
    GTEST_SKIP() << "hole punching not supported, skipping test";
  }
  Random r(SeedRandom());

  string test_path = GetTestPath("test");
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(test_path, &file));

  // Initialize a scratch buffer with random data.
  uint8_t scratch[kOneMb];
  RandomString(&scratch, kOneMb, &r);

  // Fill the file with sequences of the random data.
  LOG_TIMING(INFO, Substitute("writing $0 bytes to file", kFileSize)) {
    Slice slice(scratch, kOneMb);
    for (int i = 0; i < kFileSize; i += kOneMb) {
      ASSERT_OK(file->Write(i, slice));
    }
  }
  LOG_TIMING(INFO, "syncing file") {
    ASSERT_OK(file->Sync());
  }

  // Punch the first hole.
  LOG_TIMING(INFO, Substitute("punching first hole of size $0", kHoleSize)) {
    ASSERT_OK(file->PunchHole(0, kHoleSize));
  }
  LOG_TIMING(INFO, "syncing file") {
    ASSERT_OK(file->Sync());
  }

  // Run the benchmark.
  LOG_TIMING(INFO, Substitute("repunching $0 holes of size $1",
                              kNumRuns, kHoleSize)) {
    for (int i = 0; i < kNumRuns; i++) {
      ASSERT_OK(file->PunchHole(0, kHoleSize));
    }
  }
}

TEST_F(TestEnv, TestTruncate) {
  LOG(INFO) << "Testing Truncate()";
  string test_path = GetTestPath("test_env_wf");
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(test_path, &file));
  uint64_t size;
  ASSERT_OK(file->Size(&size));
  ASSERT_EQ(0, size);

  // Truncate to 2 MB (up).
  ASSERT_OK(file->Truncate(kTwoMb));
  ASSERT_OK(file->Size(&size));
  ASSERT_EQ(kTwoMb, size);
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(kTwoMb, size);

  // Truncate to 1 MB (down).
  ASSERT_OK(file->Truncate(kOneMb));
  ASSERT_OK(file->Size(&size));
  ASSERT_EQ(kOneMb, size);
  ASSERT_OK(env_->GetFileSize(test_path, &size));
  ASSERT_EQ(kOneMb, size);

  ASSERT_OK(file->Close());

  // Read the whole file. Ensure it is all zeroes.
  unique_ptr<RandomAccessFile> raf;
  ASSERT_OK(env_->NewRandomAccessFile(test_path, &raf));
  unique_ptr<uint8_t[]> scratch(new uint8_t[size]);
  Slice s(scratch.get(), size);
  ASSERT_OK(raf->Read(0, s));
  const uint8_t* data = s.data();
  for (int i = 0; i < size; i++) {
    ASSERT_EQ(0, data[i]) << "Not null at position " << i;
  }
}

// Write 'size' bytes of data to a file, with a simple pattern stored in it.
static void WriteTestFile(Env* env, const string& path, size_t size) {
  unique_ptr<WritableFile> wf;
  ASSERT_OK(env->NewWritableFile(path, &wf));
  faststring data;
  data.resize(size);
  for (int i = 0; i < data.size(); i++) {
    data[i] = (i * 31) & 0xff;
  }
  ASSERT_OK(wf->Append(Slice(data)));
  ASSERT_OK(wf->Close());
}

TEST_F(TestEnv, TestReadFully) {
  SeedRandom();
  const string kTestPath = GetTestPath("test");
  const int kFileSize = 64 * 1024;
  Env* env = Env::Default();

  WriteTestFile(env, kTestPath, kFileSize);
  NO_FATALS();

  // Reopen for read
  shared_ptr<RandomAccessFile> raf;
  ASSERT_OK(env_util::OpenFileForRandom(env, kTestPath, &raf));

  const int kReadLength = 10000;
  unique_ptr<uint8_t[]> scratch(new uint8_t[kReadLength]);
  Slice s(scratch.get(), kReadLength);

  // Force a short read to half the data length
  FLAGS_env_inject_short_read_bytes = kReadLength / 2;

  // Verify that Read fully reads the whole requested data.
  ASSERT_OK(raf->Read(0, s));
  VerifyTestData(s, 0);

  // Turn short reads off again
  FLAGS_env_inject_short_read_bytes = 0;

  // Verify that Read fails with an EndOfFile error EOF.
  Slice s2(scratch.get(), 200);
  Status status = raf->Read(kFileSize - 100, s2);
  ASSERT_FALSE(status.ok());
  ASSERT_TRUE(status.IsEndOfFile());
  ASSERT_STR_CONTAINS(status.ToString(), "EOF");
}

TEST_F(TestEnv, TestReadVFully) {
  // Create the file.
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(GetTestPath("foo"), &file));

  // Append to it.
  string kTestData = "abcde12345";
  ASSERT_OK(file->Write(0, kTestData));

  // Setup read parameters
  constexpr const size_t kSize1 = 5;
  uint8_t scratch1[kSize1];
  Slice result1(scratch1, kSize1);
  constexpr const size_t kSize2 = 5;
  uint8_t scratch2[kSize2];
  Slice result2(scratch2, kSize2);
  vector<Slice> results = { result1, result2 };

  // Force a short read
  FLAGS_env_inject_short_read_bytes = 3;

  // Verify that Read fully reads the whole requested data.
  ASSERT_OK(file->ReadV(0, results));
  ASSERT_EQ("abcde", result1);
  ASSERT_EQ("12345", result2);

  // Turn short reads off again
  FLAGS_env_inject_short_read_bytes = 0;

  // Verify that Read fails with an EndOfFile error at EOF.
  Status status = file->ReadV(5, results);
  ASSERT_FALSE(status.ok());
  ASSERT_TRUE(status.IsEndOfFile());
  ASSERT_STR_CONTAINS(status.ToString(), "EOF");
}

TEST_F(TestEnv, TestIOVMax) {
  Env* env = Env::Default();
  const string kTestPath = GetTestPath("test");

  const size_t slice_count = IOV_MAX + 42;
  const size_t slice_size = 5;
  const size_t data_size = slice_count * slice_size;

  NO_FATALS(WriteTestFile(env, kTestPath, data_size));

  // Reopen for read
  shared_ptr<RandomAccessFile> file;
  ASSERT_OK(env_util::OpenFileForRandom(env, kTestPath, &file));

  // Setup more results slices than IOV_MAX
  uint8_t scratch[data_size];
  vector<Slice> results;
  for (size_t i = 0; i < slice_count; i++) {
    size_t shift = slice_size * i;
    results.emplace_back(scratch + shift, slice_size);
  }

  // Force a short read too
  FLAGS_env_inject_short_read_bytes = 3;

  // Verify all the data is read
  ASSERT_OK(file->ReadV(file->GetEncryptionHeaderSize(), results));
  VerifyTestData(Slice(scratch, data_size), 0);
}

TEST_F(TestEnv, TestAppendV) {
  WritableFileOptions opts;
  LOG(INFO) << "Testing AppendV() only, NO pre-allocation";
  NO_FATALS(TestAppendV(2000, 1024, 5, true, false, opts));

  if (!fallocate_supported_) {
    LOG(INFO) << "fallocate not supported, skipping preallocated runs";
  } else {
    LOG(INFO) << "Testing AppendV() only, WITH pre-allocation";
    NO_FATALS(TestAppendV(2000, 1024, 5, true, true, opts));
    LOG(INFO) << "Testing AppendV() together with Append() and Read(), WITH pre-allocation";
    NO_FATALS(TestAppendV(128, 4096, 5, false, true, opts));
  }
}

TEST_F(TestEnv, TestGetExecutablePath) {
  string p;
  ASSERT_OK(Env::Default()->GetExecutablePath(&p));
  ASSERT_TRUE(HasSuffixString(p, "env-test")) << p;
}

TEST_F(TestEnv, TestOpenEmptyRandomAccessFile) {
  Env* env = Env::Default();
  string test_file = GetTestPath("test_file");
  NO_FATALS(WriteTestFile(env, test_file, 0));
  unique_ptr<RandomAccessFile> readable_file;
  ASSERT_OK(env->NewRandomAccessFile(test_file, &readable_file));
  uint64_t size;
  ASSERT_OK(readable_file->Size(&size));
  ASSERT_EQ(readable_file->GetEncryptionHeaderSize(), size);
}

TEST_F(TestEnv, TestOverwrite) {
  string test_path = GetTestPath("test_env_wf");

  // File does not exist, create it.
  shared_ptr<WritableFile> writer;
  ASSERT_OK(env_util::OpenFileForWrite(env_, test_path, &writer));

  // File exists, overwrite it.
  ASSERT_OK(env_util::OpenFileForWrite(env_, test_path, &writer));

  // File exists, try to overwrite (and fail).
  WritableFileOptions opts;
  opts.mode = Env::MUST_CREATE;
  Status s = env_util::OpenFileForWrite(opts,
                                        env_, test_path, &writer);
  ASSERT_TRUE(s.IsAlreadyPresent());
}

TEST_F(TestEnv, TestReopen) {
  const string test_path = GetTestPath("test_env_wf");
  constexpr const char kFirst[] = "The quick brown fox";
  constexpr const char kSecond[] = "jumps over the lazy dog";

  // Create the file and write to it.
  shared_ptr<WritableFile> writer;
  ASSERT_OK(env_util::OpenFileForWrite(env_, test_path, &writer));
  ASSERT_OK(writer->Append(kFirst));
  ASSERT_EQ(strlen(kFirst), writer->Size());
  ASSERT_OK(writer->Close());

  // Reopen it and append to it.
  WritableFileOptions reopen_opts;
  reopen_opts.mode = Env::MUST_EXIST;
  ASSERT_OK(env_util::OpenFileForWrite(reopen_opts, env_, test_path, &writer));
  ASSERT_EQ(strlen(kFirst), writer->Size());
  ASSERT_OK(writer->Append(kSecond));
  ASSERT_EQ(strlen(kFirst) + strlen(kSecond), writer->Size());
  ASSERT_OK(writer->Close());

  // Check that the file has both strings.
  shared_ptr<RandomAccessFile> reader;
  ASSERT_OK(env_util::OpenFileForRandom(env_, test_path, &reader));
  uint64_t size;
  ASSERT_OK(reader->Size(&size));
  constexpr const size_t kTotalSize =
      (ARRAYSIZE(kFirst) - 1) + (ARRAYSIZE(kSecond) - 1);
  ASSERT_EQ(kTotalSize, size);
  uint8_t scratch[kTotalSize];
  Slice s(scratch, kTotalSize);
  ASSERT_OK(reader->Read(0, s));
  ASSERT_EQ(string(kFirst) + string(kSecond), s.ToString());
}

TEST_F(TestEnv, TestIsDirectory) {
  string dir = GetTestPath("a_directory");
  ASSERT_OK(env_->CreateDir(dir));
  bool is_dir;
  ASSERT_OK(env_->IsDirectory(dir, &is_dir));
  ASSERT_TRUE(is_dir);

  string not_dir = GetTestPath("not_a_directory");
  unique_ptr<WritableFile> writer;
  ASSERT_OK(env_->NewWritableFile(not_dir, &writer));
  ASSERT_OK(env_->IsDirectory(not_dir, &is_dir));
  ASSERT_FALSE(is_dir);
}

class ResourceLimitTypeTest : public TestEnv,
                              public ::testing::WithParamInterface<Env::ResourceLimitType> {};

INSTANTIATE_TEST_SUITE_P(ResourceLimitTypes,
                         ResourceLimitTypeTest,
                         ::testing::Values(Env::ResourceLimitType::OPEN_FILES_PER_PROCESS,
                                           Env::ResourceLimitType::RUNNING_THREADS_PER_EUID));

// Regression test for KUDU-1798.
TEST_P(ResourceLimitTypeTest, TestIncreaseLimit) {
  // Increase the resource limit. It should either increase or remain the same.
  Env::ResourceLimitType t = GetParam();
  uint64_t limit_before = env_->GetResourceLimit(t);
  env_->IncreaseResourceLimit(t);
  uint64_t limit_after = env_->GetResourceLimit(t);
  ASSERT_GE(limit_after, limit_before);

  // Try again. It should definitely be the same now.
  env_->IncreaseResourceLimit(t);
  uint64_t limit_after_again = env_->GetResourceLimit(t);
  ASSERT_EQ(limit_after, limit_after_again);
}

static Status TestWalkCb(unordered_set<string>* actual,
                         Env::FileType type,
                         const string& dirname, const string& basename) {
  VLOG(1) << type << ":" << dirname << ":" << basename;
  InsertOrDie(actual, (JoinPathSegments(dirname, basename)));
  return Status::OK();
}

static Status NoopTestWalkCb(Env::FileType /*type*/,
                             const string& /*dirname*/,
                             const string& /*basename*/) {
  return Status::OK();
}

TEST_F(TestEnv, TestWalk) {
  // We test with this tree:
  //
  // /root/
  // /root/file_1
  // /root/file_2
  // /root/dir_a/file_1
  // /root/dir_a/file_2
  // /root/dir_b/file_1
  // /root/dir_b/file_2
  // /root/dir_b/dir_c/file_1
  // /root/dir_b/dir_c/file_2
  unordered_set<string> expected;
  auto create_dir = [&](const string& name) {
    ASSERT_OK(env_->CreateDir(name));
    InsertOrDie(&expected, name);
  };
  auto create_file = [&](const string& name) {
    unique_ptr<WritableFile> writer;
    ASSERT_OK(env_->NewWritableFile(name, &writer));
    InsertOrDie(&expected, writer->filename());
  };
  string root = GetTestPath("root");
  string subdir_a = JoinPathSegments(root, "dir_a");
  string subdir_b = JoinPathSegments(root, "dir_b");
  string subdir_c = JoinPathSegments(subdir_b, "dir_c");
  string file_one = "file_1";
  string file_two = "file_2";
  NO_FATALS(create_dir(root));
  NO_FATALS(create_file(JoinPathSegments(root, file_one)));
  NO_FATALS(create_file(JoinPathSegments(root, file_two)));
  NO_FATALS(create_dir(subdir_a));
  NO_FATALS(create_file(JoinPathSegments(subdir_a, file_one)));
  NO_FATALS(create_file(JoinPathSegments(subdir_a, file_two)));
  NO_FATALS(create_dir(subdir_b));
  NO_FATALS(create_file(JoinPathSegments(subdir_b, file_one)));
  NO_FATALS(create_file(JoinPathSegments(subdir_b, file_two)));
  NO_FATALS(create_dir(subdir_c));
  NO_FATALS(create_file(JoinPathSegments(subdir_c, file_one)));
  NO_FATALS(create_file(JoinPathSegments(subdir_c, file_two)));

  // Do the walk.
  unordered_set<string> actual;
  ASSERT_OK(env_->Walk(
      root, Env::PRE_ORDER,
      [&actual](Env::FileType type, const string& dirname, const string& basename) {
        return TestWalkCb(&actual, type, dirname, basename);
      }));
  ASSERT_EQ(expected, actual);
}

TEST_F(TestEnv, TestWalkNonExistentPath) {
  // A walk on a non-existent path should fail.
  Status s = env_->Walk("/not/a/real/path", Env::PRE_ORDER, &NoopTestWalkCb);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "One or more errors occurred");
}

TEST_F(TestEnv, TestWalkBadPermissions) {
  // Create a directory with mode of 0000.
  const string kTestPath = GetTestPath("asdf");
  ASSERT_OK(env_->CreateDir(kTestPath));
  struct stat stat_buf;
  PCHECK(stat(kTestPath.c_str(), &stat_buf) == 0);
  PCHECK(chmod(kTestPath.c_str(), 0000) == 0);
  SCOPED_CLEANUP({
    // Restore the old permissions so the path can be successfully deleted.
    PCHECK(chmod(kTestPath.c_str(), stat_buf.st_mode) == 0);
  });

  // A walk on a directory without execute permission should fail,
  // unless the calling process has super-user's effective ID.
  Status s = env_->Walk(kTestPath, Env::PRE_ORDER, &NoopTestWalkCb);
  if (geteuid() == 0) {
    ASSERT_TRUE(s.ok()) << s.ToString();
  } else {
    ASSERT_TRUE(s.IsIOError()) << s.ToString();
    ASSERT_STR_CONTAINS(s.ToString(), "One or more errors occurred");
  }
}

static Status TestWalkErrorCb(int* num_calls,
                              Env::FileType /*type*/,
                              const string& /*dirname*/,
                              const string& /*basename*/) {
  (*num_calls)++;
  return Status::Aborted("Returning abort status");
}

TEST_F(TestEnv, TestWalkCbReturnsError) {
  string new_dir = GetTestPath("foo");
  string new_file = "myfile";
  ASSERT_OK(env_->CreateDir(new_dir));
  unique_ptr<WritableFile> writer;
  ASSERT_OK(env_->NewWritableFile(JoinPathSegments(new_dir, new_file), &writer));
  int num_calls = 0;
  ASSERT_TRUE(env_->Walk(
      new_dir, Env::PRE_ORDER,
      [&num_calls](Env::FileType type, const string& dirname, const string& basename) {
        return TestWalkErrorCb(&num_calls, type, dirname, basename);
      }).IsIOError());

  // Once for the directory and once for the file inside it.
  ASSERT_EQ(2, num_calls);
}

TEST_F(TestEnv, TestGlob) {
  string dir = GetTestPath("glob");
  ASSERT_OK(env_->CreateDir(dir));

  vector<string> filenames = { "fuzz", "fuzzy", "fuzzyiest", "buzz" };
  vector<pair<string, size_t>> matchers = {
    { "file", 0 },
    { "fuzz", 1 },
    { "fuzz*", 3 },
    { "?uzz", 2 },
  };

  for (const auto& name : filenames) {
    unique_ptr<WritableFile> file;
    ASSERT_OK(env_->NewWritableFile(JoinPathSegments(dir, name), &file));
  }

  for (const auto& matcher : matchers) {
    SCOPED_TRACE(Substitute("pattern: $0, expected matches: $1",
                                     matcher.first, matcher.second));
    vector<string> matches;
    ASSERT_OK(env_->Glob(JoinPathSegments(dir, matcher.first), &matches));
    ASSERT_EQ(matcher.second, matches.size());
  }
}

// Test that the status returned when 'glob' fails with a permission
// error is reasonable.
TEST_F(TestEnv, TestGlobPermissionDenied) {
  string dir = GetTestPath("glob");
  ASSERT_OK(env_->CreateDir(dir));
  chmod(dir.c_str(), 0000);
  SCOPED_CLEANUP({
      chmod(dir.c_str(), 0700);
    });
  vector<string> matches;
  Status s = env_->Glob(JoinPathSegments(dir, "*"), &matches);
  if (geteuid() == 0) {
    ASSERT_TRUE(s.ok()) << s.ToString();
  } else {
    ASSERT_STR_MATCHES(s.ToString(), "IO error: glob failed for /.*: Permission denied");
  }
}

TEST_F(TestEnv, TestGetBlockSize) {
  uint64_t block_size;

  // Does not exist.
  ASSERT_TRUE(env_->GetBlockSize("does_not_exist", &block_size).IsNotFound());

  // Try with a directory.
  ASSERT_OK(env_->GetBlockSize(".", &block_size));
  ASSERT_GT(block_size, 0);

  // Try with a file.
  string path = GetTestPath("foo");
  unique_ptr<WritableFile> writer;
  ASSERT_OK(env_->NewWritableFile(path, &writer));
  ASSERT_OK(env_->GetBlockSize(path, &block_size));
  ASSERT_GT(block_size, 0);
}

TEST_F(TestEnv, TestGetFileModifiedTime) {
  string path = GetTestPath("mtime");
  unique_ptr<WritableFile> writer;
  ASSERT_OK(env_->NewWritableFile(path, &writer));

  int64_t initial_time;
  ASSERT_OK(env_->GetFileModifiedTime(writer->filename(), &initial_time));

  // HFS has 1 second mtime granularity.
  AssertEventually([&] {
    int64_t after_time;
    ASSERT_OK(writer->Append(" "));
    ASSERT_OK(writer->Sync());
    ASSERT_OK(env_->GetFileModifiedTime(writer->filename(), &after_time));
    ASSERT_LT(initial_time, after_time);
  }, MonoDelta::FromSeconds(5));
  NO_PENDING_FATALS();
}

TEST_F(TestEnv, TestRWFile) {
  // Create the file.
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(GetTestPath("foo"), &file));

  // Append to it.
  constexpr const char kTestData[] = "abcde";
  ASSERT_OK(file->Write(0, kTestData));

  // Read from it.
  uint8_t scratch[ARRAYSIZE(kTestData) - 1];
  Slice result(scratch, strlen(kTestData));
  ASSERT_OK(file->Read(0, result));
  ASSERT_EQ(kTestData, result);
  uint64_t sz;
  ASSERT_OK(file->Size(&sz));
  ASSERT_EQ(strlen(kTestData), sz);

  // Read into multiple buffers
  constexpr const size_t kSize1 = 3;
  uint8_t scratch1[kSize1];
  Slice result1(scratch1, kSize1);
  constexpr const size_t kSize2 = 2;
  uint8_t scratch2[kSize2];
  Slice result2(scratch2, kSize2);
  vector<Slice> results = { result1, result2 };
  ASSERT_OK(file->ReadV(0, results));
  ASSERT_EQ("abc", result1);
  ASSERT_EQ("de", result2);

  // Write past the end of the file and rewrite some of the interior.
  ASSERT_OK(file->Write(strlen(kTestData) * 2, kTestData));
  ASSERT_OK(file->Write(strlen(kTestData), kTestData));
  ASSERT_OK(file->Write(1, kTestData));
  constexpr const char kNewTestData[] = "aabcdebcdeabcde";
  uint8_t scratch3[ARRAYSIZE(kNewTestData) - 1];
  Slice result3(scratch3, strlen(kNewTestData));
  ASSERT_OK(file->Read(0, result3));

  // Retest.
  ASSERT_EQ(kNewTestData, result3);
  ASSERT_OK(file->Size(&sz));
  ASSERT_EQ(strlen(kNewTestData), sz);

  // Make sure we can't overwrite it.
  RWFileOptions opts;
  opts.mode = Env::MUST_CREATE;
  ASSERT_TRUE(env_->NewRWFile(opts, GetTestPath("foo"), &file).IsAlreadyPresent());

  // Reopen it without truncating the existing data.
  opts.mode = Env::MUST_EXIST;
  ASSERT_OK(env_->NewRWFile(opts, GetTestPath("foo"), &file));
  uint8_t scratch4[ARRAYSIZE(kNewTestData) - 1];
  Slice result4(scratch4, strlen(kNewTestData));
  ASSERT_OK(file->Read(0, result4));
  ASSERT_EQ(kNewTestData, result4);

  // Test CREATE_OR_OPEN semantics on a new file.
  const string bar_path = GetTestPath("bar");
  unique_ptr<RWFile> file_two;
  opts.mode = Env::CREATE_OR_OPEN;
  ASSERT_FALSE(env_->FileExists(bar_path));
  ASSERT_OK(env_->NewRWFile(opts, bar_path, &file_two));
  ASSERT_TRUE(env_->FileExists(bar_path));
  ASSERT_OK(file_two->Write(0, kTestData));
  ASSERT_OK(file_two->Size(&sz));
  ASSERT_EQ(strlen(kTestData), sz);

  ASSERT_OK(env_->NewRWFile(opts, bar_path, &file_two));
  ASSERT_OK(file_two->Size(&sz));
  ASSERT_EQ(strlen(kTestData), sz);
}

// Opening an RWFile for random access only changes the kernel's readahead
// behavior: writes, reads and reopening work as without it.
TEST_F(TestEnv, TestRWFileRandomAccess) {
  const string kPath = GetTestPath("random_access");
  // Two writes of different lengths and contents, so that reads at the wrong
  // offset or in the wrong order are detected.
  constexpr const char kFirst[] = "abcd";
  constexpr const char kSecond[] = "efghij";
  RWFileOptions opts;
  opts.random_access = true;
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile(opts, kPath, &file));
  ASSERT_OK(file->Write(0, kFirst));
  ASSERT_OK(file->Write(strlen(kFirst), kSecond));
  ASSERT_OK(file->Sync());

  uint8_t scratch[ARRAYSIZE(kSecond) - 1];
  Slice result(scratch, strlen(kSecond));
  ASSERT_OK(file->Read(strlen(kFirst), result));
  ASSERT_EQ(kSecond, result);
  ASSERT_OK(file->Close());

  opts.mode = Env::MUST_EXIST;
  ASSERT_OK(env_->NewRWFile(opts, kPath, &file));
  uint64_t sz;
  ASSERT_OK(file->Size(&sz));
  ASSERT_EQ(strlen(kFirst) + strlen(kSecond), sz);
  result = Slice(scratch, strlen(kFirst));
  ASSERT_OK(file->Read(0, result));
  ASSERT_EQ(kFirst, result);

  // Vectored read at a non-zero offset into slices of different sizes,
  // spanning the boundary between the two writes.
  uint8_t scratch1[2];
  uint8_t scratch2[5];
  Slice results[] = { Slice(scratch1, sizeof(scratch1)),
                      Slice(scratch2, sizeof(scratch2)) };
  ASSERT_OK(file->ReadV(1, results));
  ASSERT_EQ("bc", results[0]);
  ASSERT_EQ("defgh", results[1]);
}

TEST_F(TestEnv, TestCanonicalize) {
  vector<string> synonyms = { GetTestPath("."), GetTestPath("./."), GetTestPath(".//./") };
  for (const string& synonym : synonyms) {
    string result;
    ASSERT_OK(env_->Canonicalize(synonym, &result));
    ASSERT_EQ(test_dir_, result);
  }

  const string dir = GetTestPath("some_dir");
  ASSERT_OK(env_->CreateDir(dir));
  string result;
  ASSERT_OK(env_->Canonicalize(dir + "/", &result));
  ASSERT_EQ(dir, result);

  ASSERT_TRUE(env_->Canonicalize(dir + "/bar", nullptr).IsNotFound());
}

TEST_F(TestEnv, TestGetTotalRAMBytes) {
  int64_t ram = 0;
  ASSERT_OK(env_->GetTotalRAMBytes(&ram));

  // Can't test much about it.
  ASSERT_GT(ram, 0);
}

// Test that CopyFile() copies all the bytes properly.
TEST_F(TestEnv, TestCopyFile) {
  string orig_path = GetTestPath("test");
  string copy_path = orig_path + ".copy";
  const int kFileSize = 1024 * 1024 + 11; // Some odd number of bytes.

  Env* env = Env::Default();
  NO_FATALS(WriteTestFile(env, orig_path, kFileSize));
  ASSERT_OK(env_util::CopyFile(env, orig_path, copy_path, WritableFileOptions()));
  unique_ptr<RandomAccessFile> copy;
  ASSERT_OK(env->NewRandomAccessFile(copy_path, &copy));
  NO_FATALS(ReadAndVerifyTestData(copy.get(), copy->GetEncryptionHeaderSize(), kFileSize));
}

// Simple regression test for NewTempRWFile().
TEST_F(TestEnv, TestTempRWFile) {
  string tmpl = "foo.XXXXXX";
  string path;
  unique_ptr<RWFile> file;

  ASSERT_OK(env_->NewTempRWFile(RWFileOptions(), tmpl, &path, &file));
  ASSERT_NE(path, tmpl);
  ASSERT_EQ(0, path.find("foo."));
  ASSERT_OK(file->Close());
  ASSERT_OK(env_->DeleteFile(path));
}

// Test that when we write data to disk we see SpaceInfo.free_bytes go down.
TEST_F(TestEnv, TestGetSpaceInfoFreeBytes) {
  const string kDataDir = GetTestPath("parent");
  const string kTestFilePath = JoinPathSegments(kDataDir, "testfile");
  const int kFileSizeBytes = 256;
  ASSERT_OK(env_->CreateDir(kDataDir));

  // Loop in case there are concurrent tests running that are modifying the
  // filesystem.
  ASSERT_EVENTUALLY([&] {
    if (env_->FileExists(kTestFilePath)) {
      ASSERT_OK(env_->DeleteFile(kTestFilePath)); // Clean up the previous iteration.
    }
    SpaceInfo before_space_info;
    ASSERT_OK(env_->GetSpaceInfo(kDataDir, &before_space_info));

    NO_FATALS(WriteTestFile(env_, kTestFilePath, kFileSizeBytes));

    SpaceInfo after_space_info;
    ASSERT_OK(env_->GetSpaceInfo(kDataDir, &after_space_info));
    ASSERT_GE(before_space_info.free_bytes - after_space_info.free_bytes, kFileSizeBytes);
  });
}

// Basic sanity check for GetSpaceInfo().
TEST_F(TestEnv, TestGetSpaceInfoBasicInvariants) {
  string path = GetTestDataDirectory();
  SpaceInfo space_info;
  ASSERT_OK(env_->GetSpaceInfo(path, &space_info));
  ASSERT_GT(space_info.capacity_bytes, 0);
  ASSERT_LE(space_info.free_bytes, space_info.capacity_bytes);
  VLOG(1) << "Path " << path << " has capacity "
          << HumanReadableNumBytes::ToString(space_info.capacity_bytes)
          << " (" << HumanReadableNumBytes::ToString(space_info.free_bytes) << " free)";
}

TEST_F(TestEnv, TestChangeDir) {
  string orig_dir;
  ASSERT_OK(env_->GetCurrentWorkingDir(&orig_dir));

  string cwd;
  ASSERT_OK(env_->ChangeDir("/"));
  ASSERT_OK(env_->GetCurrentWorkingDir(&cwd));
  ASSERT_EQ("/", cwd);

  ASSERT_OK(env_->ChangeDir(test_dir_));
  ASSERT_OK(env_->GetCurrentWorkingDir(&cwd));
  ASSERT_EQ(test_dir_, cwd);

  ASSERT_OK(env_->ChangeDir(orig_dir));
  ASSERT_OK(env_->GetCurrentWorkingDir(&cwd));
  ASSERT_EQ(orig_dir, cwd);
}

TEST_F(TestEnv, TestGetExtentMap) {
  // In order to force filesystems that use delayed allocation to write out the
  // extents, we must Sync() after the file is done growing, and that should
  // trigger a real fsync() to the filesystem.
  FLAGS_never_fsync = false;

  const string kTestFilePath = GetTestPath("foo");
  const int kFileSizeBytes = 1024*1024;

  // Create a test file of a particular size.
  unique_ptr<RWFile> f;
  ASSERT_OK(env_->NewRWFile(kTestFilePath, &f));
  ASSERT_OK(f->PreAllocate(0, kFileSizeBytes, RWFile::CHANGE_FILE_SIZE));
  ASSERT_OK(f->Sync());

  // The number and distribution of extents differs depending on the
  // filesystem; this just provides coverage of the code path.
  RWFile::ExtentMap extents;
  Status s = f->GetExtentMap(&extents);
  if (s.IsNotSupported()) {
    LOG(INFO) << "GetExtentMap() not supported, skipping test";
    return;
  }
  ASSERT_OK(s);
  SCOPED_TRACE(extents);
  int num_extents = extents.size();
  ASSERT_GT(num_extents, 0) <<
      "There should have been at least one extent in the file";

  uint64_t fs_block_size;
  ASSERT_OK(env_->GetBlockSize(kTestFilePath, &fs_block_size));

  // Look for an extent to punch. We want an extent that's at least three times
  // the block size so that we can punch out the "middle" fs block and thus
  // split the extent in half.
  uint64_t found_offset = 0;
  for (const auto& e : extents) {
    if (e.second >= (fs_block_size * 3)) {
      found_offset = e.first + fs_block_size;
      break;
    }
  }
  ASSERT_GT(found_offset, 0) << "Couldn't find extent to split";

  // Punch out a hole and split the extent.
  s = f->PunchHole(found_offset, fs_block_size);
  LOG(INFO) << Substitute("Punched a $0 byte sized hole at offset $1", fs_block_size, found_offset);
  if (s.IsNotSupported()) {
    LOG(INFO) << "PunchHole() not supported, skipping this part of the test";
    return;
  }
  ASSERT_OK(s);
  ASSERT_OK(f->Sync());

  // Test the extent map; there should be one more extent.
  ASSERT_OK(f->GetExtentMap(&extents));
  ASSERT_EQ(num_extents + 1, extents.size()) <<
      "Punching a hole should have increased the number of extents by one";
}

TEST_F(TestEnv, TestInjectEIO) {
  // Use two files to fail with.
  FLAGS_crash_on_eio = false;
  const string kTestRWPath1 = GetTestPath("test_env_rw_file1");
  unique_ptr<RWFile> rw1;
  ASSERT_OK(env_->NewRWFile(kTestRWPath1, &rw1));

  const string kTestRWPath2 = GetTestPath("test_env_rw_file2");
  unique_ptr<RWFile> rw2;
  ASSERT_OK(env_->NewRWFile(kTestRWPath2, &rw2));

  // Inject EIOs to all operations that might result in an EIO, without
  // specifying a glob pattern (not specifying the glob pattern will inject
  // EIOs wherever possible by default).
  FLAGS_env_inject_eio = 1.0;
  uint64_t size;
  Status s = rw1->Size(&size);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");
  s = rw2->Size(&size);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");

  // Specify and verify that both files should fail by matching glob patterns
  // to of each's literal paths.
  FLAGS_env_inject_eio_globs = Substitute("$0,$1", kTestRWPath1, kTestRWPath2);
  Slice result;
  s = rw1->Read(0, result);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");
  s = rw2->Size(&size);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");

  // Inject EIOs to all operations that might result in an EIO across paths,
  // specified with a glob pattern.
  FLAGS_env_inject_eio_globs = "*";
  Slice data("data");
  s = rw1->Write(0, data);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");
  s = rw2->Size(&size);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");

  // Specify and verify that one of the files should fail by matching a glob
  // pattern of one of the literal paths.
  FLAGS_env_inject_eio_globs = kTestRWPath1;
  s = rw1->Size(&size);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");
  ASSERT_OK(rw2->Write(0, data));

  // Specify the directory of one of the files and ensure that fails.
  FLAGS_env_inject_eio_globs = JoinPathSegments(DirName(kTestRWPath2), "**");
  s = rw2->Sync();
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");

  // Specify a directory and check that failed directory operations are caught.
  FLAGS_env_inject_eio_globs = DirName(kTestRWPath2);
  s = env_->SyncDir(DirName(kTestRWPath2));
  ASSERT_TRUE(s.IsIOError());
  ASSERT_STR_CONTAINS(s.ToString(), "INJECTED FAILURE");

  // Specify that neither file fails.
  FLAGS_env_inject_eio_globs = "neither_path";
  ASSERT_OK(rw1->Close());
  ASSERT_OK(rw2->Close());
}

TEST_F(TestEnv, TestCreateSymlink) {
  const string kSrc = JoinPathSegments(test_dir_, "foo");
  const string kDst = JoinPathSegments(test_dir_, "bar");
  ASSERT_OK(env_->CreateDir(kSrc));
  ASSERT_OK(env_->CreateSymLink(kSrc, kDst));

  unique_ptr<WritableFile> file;
  ASSERT_OK(env_->NewWritableFile(WritableFileOptions(),
                                  JoinPathSegments(kSrc, "foobar"),
                                  &file));

  ASSERT_TRUE(env_->FileExists(JoinPathSegments(kDst, "foobar")));
}

TEST_F(TestEnv, TestCreateFifo) {
  const string kFifo = JoinPathSegments(test_dir_, "fifo");
  unique_ptr<Fifo> fifo;
  // Open a fifo for reads and writes.
  ASSERT_OK(env_->NewFifo(kFifo, &fifo));
  thread t([&] {
    ASSERT_OK(fifo->OpenForReads());
  });
  ASSERT_OK(fifo->OpenForWrites());
  t.join();

  Slice data("it's the final countdown");
  ssize_t written;
  RETRY_ON_EINTR(written, write(fifo->write_fd(), data.data(), data.size()));
  ASSERT_EQ(data.size(), written);
  char buf[32];
  ssize_t n;
  RETRY_ON_EINTR(n, read(fifo->read_fd(), buf, arraysize(buf)));
  ASSERT_EQ(data.size(), n);
  Slice read_data(buf, n);
  ASSERT_EQ(data, read_data);

  // Trying to create the same fifo should fail.
  Status s = env_->NewFifo(kFifo, &fifo);
  ASSERT_TRUE(s.IsAlreadyPresent()) << s.ToString();

  // Until our fifo gets deleted.
  ASSERT_OK(env_->DeleteFile(kFifo));
  ASSERT_OK(env_->NewFifo(kFifo, &fifo));
}

class FsSyncControlTest : public TestEnv,
                          public ::testing::WithParamInterface<tuple<bool, bool>> {
 public:
  FsSyncControlTest()
      : no_sync_(std::get<0>(GetParam())),
        use_fsync_(std::get<1>(GetParam())),
        slice_(scratch_, kBufSize),
        trace_(new Trace) {
  }

  void SetUp() override {
    FLAGS_never_fsync = no_sync_;
    FLAGS_env_use_fsync = use_fsync_;
  }

 protected:
  static void VerifyNewFileMetrics(const TraceMetrics& m) {
    ASSERT_EQ(0, m.GetMetric(TC_FSYNC));
    ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
    ASSERT_EQ(0, m.GetMetric(TC_SYNC_FILE_RANGE));
  }

  static void VerifyPreSyncMetrics(const TraceMetrics& m) {
    return VerifyNewFileMetrics(m);
  }

  void VerifyPostSyncMetrics(const TraceMetrics& m) const {
    if (use_fsync_) {
      ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FSYNC));
      ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
    } else {
      ASSERT_EQ(0, m.GetMetric(TC_FSYNC));
      ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FDATASYNC));
    }
    ASSERT_EQ(0, m.GetMetric(TC_SYNC_FILE_RANGE));
  }

  void VerifyPostFlushMetrics(const TraceMetrics& m) const {
    #if defined(__linux__)
      // The sync_file_range metric should be incremented by 1.
      ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_SYNC_FILE_RANGE));
      // fsync()/fdatasync() metrics stay as-is.
      if (use_fsync_) {
        ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FSYNC));
        ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
      } else {
        ASSERT_EQ(0, m.GetMetric(TC_FSYNC));
        ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FDATASYNC));
      }
    #elif defined(__APPLE__)
      ASSERT_EQ(0, m.GetMetric(TC_SYNC_FILE_RANGE));
      if (use_fsync_) {
        ASSERT_EQ(no_sync_ ? 0 : 2, m.GetMetric(TC_FSYNC));
        ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
      } else {
        ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FSYNC));
        ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FDATASYNC));
      }
    #endif
  }

  // This should be multiple of page size on supported OS/arch combinations
  // to allow for sync_file_range() calls to succeed.
  static constexpr const size_t kBufSize = 64 * 1024;

  const bool no_sync_;
  const bool use_fsync_;
  uint8_t scratch_[kBufSize];
  Slice slice_;
  scoped_refptr<Trace> trace_;
};

INSTANTIATE_TEST_SUITE_P(SyncFlags,
                         FsSyncControlTest,
                         ::testing::Combine(testing::Bool(), testing::Bool()),
                         [](const auto& info) {
                           return Substitute("NoSync_$0_UseFsync_$1",
                                             std::get<0>(info.param) ? 1 : 0,
                                             std::get<1>(info.param) ? 1 : 0);
                         });

TEST_P(FsSyncControlTest, WritableFileControls) {
  ADOPT_TRACE(trace_.get());
  unique_ptr<WritableFile> file;
  ASSERT_OK(env_->NewWritableFile(GetTestPath("writable_file_controls"), &file));

  const auto& m = *(trace_->metrics());
  NO_FATALS(VerifyNewFileMetrics(m));

  ASSERT_OK(file->Append(slice_));

  NO_FATALS(VerifyPreSyncMetrics(m));
  ASSERT_OK(file->Sync());
  NO_FATALS(VerifyPostSyncMetrics(m));

  ASSERT_OK(file->Flush(WritableFile::FLUSH_SYNC));
  NO_FATALS(VerifyPostFlushMetrics(m));
}

TEST_P(FsSyncControlTest, RwFileControls) {
  ADOPT_TRACE(trace_.get());
  unique_ptr<RWFile> file;
  ASSERT_OK(env_->NewRWFile({}, GetTestPath("rw_file_controls"), &file));

  const auto& m = *(trace_->metrics());
  NO_FATALS(VerifyNewFileMetrics(m));

  ASSERT_OK(file->Write(0, slice_));

  NO_FATALS(VerifyPreSyncMetrics(m));
  ASSERT_OK(file->Sync());
  NO_FATALS(VerifyPostSyncMetrics(m));

  ASSERT_OK(file->Flush(RWFile::FLUSH_SYNC, 0, kBufSize / 2));
  NO_FATALS(VerifyPostFlushMetrics(m));
}

TEST_P(FsSyncControlTest, DirControls) {
  const auto& dir_path = GetTestDataDirectory();

  ADOPT_TRACE(trace_.get());
  const auto& m = *(trace_->metrics());

  ASSERT_EQ(0, m.GetMetric(TC_FSYNC));
  ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
  ASSERT_EQ(0, m.GetMetric(TC_SYNC_FILE_RANGE));

  ASSERT_OK(env_->SyncDir(dir_path));

  // Env::SyncDir() invokes only fsync() on the directory descriptor.
  // It does so unless --never_fsync is set 'true'.
  ASSERT_EQ(no_sync_ ? 0 : 1, m.GetMetric(TC_FSYNC));
  ASSERT_EQ(0, m.GetMetric(TC_FDATASYNC));
  ASSERT_EQ(0, m.GetMetric(TC_SYNC_FILE_RANGE));
}

class TestEncryptedEnv : public TestEnv, public ::testing::WithParamInterface<int> {
 public:
  void SetUp() override {
    SetEncryptionFlags(true);
    FLAGS_encryption_key_length = GetParam();
  }
};

INSTANTIATE_TEST_SUITE_P(TestEncryption, TestEncryptedEnv, ::testing::Values(128, 192, 256));

TEST_P(TestEncryptedEnv, TestEncryption) {
  const string kFile = JoinPathSegments(test_dir_, "encrypted_file");
  unique_ptr<RWFile> rw;
  RWFileOptions opts;
  opts.is_sensitive = true;
  ASSERT_OK(env_->NewRWFile(opts, kFile, &rw));

  constexpr const char kTestData[] =
      "Hello world! This text is slightly longer than usual to make sure multiple blocks are "
      "encrypted and we can read at unaligned offsets correctly. Lorem ipsum dolor sit amet, "
      "consectetur adipiscing elit.";

  constexpr const char kTestData2[] =
      "We also need to append to this file to make sure initialization vectors are calculated "
      "correctly.";

  ASSERT_OK(rw->Write(env_->GetEncryptionHeaderSize(), kTestData));
  ASSERT_OK(rw->Write(env_->GetEncryptionHeaderSize() + strlen(kTestData), kTestData2));

  // Setup read parameters
  constexpr const size_t size1 = 9;
  uint8_t scratch1[size1];
  Slice result1(scratch1, size1);
  constexpr const size_t size2 = 19;
  uint8_t scratch2[size2];
  Slice result2(scratch2, size2);
  vector<Slice> results = { result1, result2 };

  // Reading back from the RWFile should succeed
  ASSERT_OK(rw->ReadV(env_->GetEncryptionHeaderSize() + 13, results));
  ASSERT_EQ("This text", result1);
  ASSERT_EQ(" is slightly longer", result2);

  ASSERT_OK(rw->Close());

  unique_ptr<RandomAccessFile> unencrpyted;
  RandomAccessFileOptions unencrpyted_opts;
  unencrpyted_opts.is_sensitive = false;
  ASSERT_OK(env_->NewRandomAccessFile(unencrpyted_opts, kFile, &unencrpyted));

  // Treating it as an unencrypted file should yield garbage and not contain the
  // cleartext written to the file.
  string unencrypted_string;
  ASSERT_OK(unencrpyted->Read(env_->GetEncryptionHeaderSize(), unencrypted_string));
  ASSERT_EQ(string::npos, unencrypted_string.find("This text is slightly longer"));

  // Check if the file can be read into a SequentialFile.
  unique_ptr<SequentialFile> seq_file;
  SequentialFileOptions seq_opts;
  seq_opts.is_sensitive = true;
  ASSERT_OK(env_->NewSequentialFile(seq_opts, kFile, &seq_file));

  ASSERT_OK(seq_file->Read(&result1));
  ASSERT_OK(seq_file->Read(&result2));
  ASSERT_EQ("Hello wor", result1);
  ASSERT_EQ("ld! This text is sl", result2);

  // Check if the file can be read into a RandomAccessFile if treated properly
  // as an encrypted file.
  unique_ptr<RandomAccessFile> random;
  RandomAccessFileOptions random_opts;
  random_opts.is_sensitive = true;
  ASSERT_OK(env_->NewRandomAccessFile(random_opts, kFile, &random));
  constexpr const size_t kSize =
      (ARRAYSIZE(kTestData) - 1) + (ARRAYSIZE(kTestData2) - 1);
  uint8_t scratch[kSize];
  Slice result(scratch, kSize);
  ASSERT_OK(random->Read(env_->GetEncryptionHeaderSize(), result));
  ASSERT_EQ(string(kTestData) + string(kTestData2), result);

  // Read a SequentialFile until EOF.
  ASSERT_OK(env_->NewSequentialFile(seq_opts, kFile, &seq_file));
  uint8_t scratch3[kSize + 10];
  Slice result3(scratch3, kSize + 10);
  ASSERT_OK(seq_file->Read(&result3));
  ASSERT_EQ(string(kTestData) + string(kTestData2), result3);
}

// Verifies that for an encrypted RandomAccessFile, the (ReadRaw + Decrypt)
// pair is byte-equivalent to the plaintext-returning Read() path, including
// the per-slice all-zero short-circuit inside DoDecryptV (which is what allows
// KUDU-2260-style trailing-zero recovery to still work when callers cache the
// ciphertext in memory and re-decrypt small slices on demand).
TEST_P(TestEncryptedEnv, TestReadRawAndDecrypt) {
  const string kFile = JoinPathSegments(test_dir_, "encrypted_file_readraw");
  RWFileOptions rw_opts;
  rw_opts.is_sensitive = true;
  unique_ptr<RWFile> rw;
  ASSERT_OK(env_->NewRWFile(rw_opts, kFile, &rw));

  const size_t header_size = env_->GetEncryptionHeaderSize();
  // Write a chunk of non-zero plaintext followed by an explicit run of
  // zeros, mimicking a metadata file whose tail was lost to an interrupted
  // write (the kernel persists the new file size, the new data is still
  // all-zero on disk).
  const string kPlaintext =
      "metadata-record-0;metadata-record-1;metadata-record-2;trailing-zero-tail";
  const size_t kZeroTail = 256;
  ASSERT_OK(rw->Write(header_size, kPlaintext));
  // Extending via Truncate() leaves a zero-filled tail; on encrypted files
  // this means the on-disk ciphertext for that region is all zeros, NOT
  // some random keystream.
  ASSERT_OK(rw->Truncate(header_size + kPlaintext.size() + kZeroTail));
  ASSERT_OK(rw->Close());

  RandomAccessFileOptions raf_opts;
  raf_opts.is_sensitive = true;
  unique_ptr<RandomAccessFile> raf;
  ASSERT_OK(env_->NewRandomAccessFile(raf_opts, kFile, &raf));
  ASSERT_EQ(header_size, raf->GetEncryptionHeaderSize());

  uint64_t file_size = 0;
  ASSERT_OK(raf->Size(&file_size));
  ASSERT_EQ(header_size + kPlaintext.size() + kZeroTail, file_size);

  const size_t payload_size = file_size - header_size;
  faststring ciphertext;
  ciphertext.resize(payload_size);

  // ReadRaw() at offset == 0 (start of the encryption header) and pulling the
  // header_size + payload bytes is allowed; the wrapper must not attempt to
  // decrypt or to apply the GetEncryptionHeaderSize() lower-bound check.
  faststring full_raw;
  full_raw.resize(file_size);
  ASSERT_OK(raf->ReadRaw(/*raw_offset=*/0, Slice(full_raw.data(), file_size)));

  // ReadRaw() of only the payload region (skipping the encryption header) is
  // the call shape MemoryReadableFile uses; verify it returns the same bytes
  // as the matching prefix of the full read.
  ASSERT_OK(raf->ReadRaw(header_size, Slice(ciphertext.data(), payload_size)));
  ASSERT_EQ(Slice(full_raw.data() + header_size, payload_size),
            Slice(ciphertext.data(), payload_size));

  // For the zero-filled tail the ciphertext on disk must literally be zeros
  // (otherwise per-slice IsAllZeros() in DoDecryptV wouldn't be able to
  // recover the plaintext zeros at startup).
  ASSERT_TRUE(IsAllZeros(Slice(ciphertext.data() + kPlaintext.size(),
                               kZeroTail)));

  // Now exercise the "cached ciphertext + per-slice Decrypt()" pattern, which
  // is exactly how MemoryReadableFile serves reads against encrypted metadata.
  // 1) A small plaintext-region slice: must round-trip to the original bytes.
  const size_t kProbeOffset = 8;
  const size_t kProbeSize = 32;
  ASSERT_LT(kProbeOffset + kProbeSize, kPlaintext.size());
  faststring probe;
  probe.assign_copy(ciphertext.data() + kProbeOffset, kProbeSize);
  Slice probe_slice(probe.data(), kProbeSize);
  ASSERT_OK(raf->Decrypt(header_size + kProbeOffset,
                         ArrayView<Slice>(&probe_slice, 1)));
  ASSERT_EQ(kPlaintext.substr(kProbeOffset, kProbeSize),
            probe_slice.ToString());

  // 2) A small slice carved out of the zero tail: per-slice IsAllZeros() must
  // short-circuit and leave the bytes as zeros, so the buffer stays all-zero
  // after Decrypt(). This is the invariant KUDU-2260 trailing-zero recovery
  // depends on.
  const size_t kTailProbeSize = 64;
  ASSERT_LT(kTailProbeSize, kZeroTail);
  faststring tail_probe;
  tail_probe.assign_copy(ciphertext.data() + kPlaintext.size(), kTailProbeSize);
  Slice tail_slice(tail_probe.data(), kTailProbeSize);
  ASSERT_OK(raf->Decrypt(header_size + kPlaintext.size(),
                         ArrayView<Slice>(&tail_slice, 1)));
  ASSERT_TRUE(IsAllZeros(tail_slice));

  // 3) A vector Decrypt() over multiple contiguous non-all-zero slices must
  // behave the same as decrypting each slice individually. (Per the contract
  // on RandomAccessFile::Decrypt(), this equivalence is *not* guaranteed when
  // an interior slice is all-zero ciphertext, since the implementation may
  // short-circuit it and leave the keystream un-advanced; the per-slice
  // all-zero case is covered by probe (2) above.)
  const size_t kS1 = 16;
  const size_t kS2 = 24;
  ASSERT_LT(kS1 + kS2, kPlaintext.size());
  faststring v1, v2;
  v1.assign_copy(ciphertext.data(), kS1);
  v2.assign_copy(ciphertext.data() + kS1, kS2);
  Slice s1(v1.data(), kS1);
  Slice s2(v2.data(), kS2);
  vector<Slice> vec = { s1, s2 };
  ASSERT_OK(raf->Decrypt(header_size, ArrayView<Slice>(vec)));
  ASSERT_EQ(kPlaintext.substr(0, kS1), s1.ToString());
  ASSERT_EQ(kPlaintext.substr(kS1, kS2), s2.ToString());
}

// On an unencrypted file, ReadRaw() must behave like Read() and Decrypt() must
// be a no-op. This is what allows the in-memory replay shim to treat both
// flavors uniformly.
TEST_F(TestEnv, TestReadRawAndDecryptUnencrypted) {
  const string kFile = JoinPathSegments(test_dir_, "plaintext_file_readraw");
  RWFileOptions rw_opts;
  rw_opts.is_sensitive = false;
  unique_ptr<RWFile> rw;
  ASSERT_OK(env_->NewRWFile(rw_opts, kFile, &rw));
  const string kPlaintext = "lorem-ipsum-no-encryption-here";
  ASSERT_OK(rw->Write(0, kPlaintext));
  ASSERT_OK(rw->Close());

  RandomAccessFileOptions raf_opts;
  raf_opts.is_sensitive = false;
  unique_ptr<RandomAccessFile> raf;
  ASSERT_OK(env_->NewRandomAccessFile(raf_opts, kFile, &raf));
  ASSERT_EQ(0, raf->GetEncryptionHeaderSize());

  faststring buf;
  buf.resize(kPlaintext.size());
  ASSERT_OK(raf->ReadRaw(0, Slice(buf.data(), buf.size())));
  ASSERT_EQ(kPlaintext, buf.ToString());

  // Decrypt() must be a no-op: the buffer must come out unchanged.
  Slice s(buf.data(), buf.size());
  ASSERT_OK(raf->Decrypt(0, ArrayView<Slice>(&s, 1)));
  ASSERT_EQ(kPlaintext, s.ToString());
}

TEST_P(TestEncryptedEnv, TestPreallocatedReadEncryptedFile) {
  const string kFile = JoinPathSegments(test_dir_, "encrypted_file");
  unique_ptr<RWFile> rw;
  RWFileOptions opts;
  opts.is_sensitive = true;
  ASSERT_OK(env_->NewRWFile(opts, kFile, &rw));

  ASSERT_OK(rw->PreAllocate(0, 1024, RWFile::CHANGE_FILE_SIZE));

  constexpr const size_t kSize = 10;
  uint8_t scratch[kSize];
  Slice result(scratch, kSize);
  vector<Slice> results = {result};
  ASSERT_OK(rw->ReadV(env_->GetEncryptionHeaderSize(), results));
  ASSERT_TRUE(IsAllZeros(result));
}

TEST_P(TestEncryptedEnv, TestEncryptionMultipleSlices) {
  const string kFile = JoinPathSegments(test_dir_, "encrypted_file");
  unique_ptr<RWFile> rw;
  RWFileOptions opts;
  opts.is_sensitive = true;
  ASSERT_OK(env_->NewRWFile(opts, kFile, &rw));

  vector<Slice> data = {"foo", "bar", "hello", "world"};

  ASSERT_OK(rw->WriteV(env_->GetEncryptionHeaderSize(), data));

  uint8_t scratch[16];
  Slice result(scratch, 16);
  ASSERT_OK(rw->Read(env_->GetEncryptionHeaderSize(), result));
  ASSERT_EQ("foobarhelloworld", result);
}

}  // namespace kudu
