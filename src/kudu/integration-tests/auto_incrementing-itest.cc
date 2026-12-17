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
//
// Integration test for flexible partitioning (eg buckets, range partitioning
// of PK subsets, etc).

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <ostream>
#include <set>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "kudu/client/client.h"
#include "kudu/client/schema.h"
#include "kudu/client/write_op.h"
#include "kudu/common/common.pb.h"
#include "kudu/common/partial_row.h"
#include "kudu/common/schema.h"
#include "kudu/common/wire_protocol.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/log.pb.h"
#include "kudu/consensus/log_index.h"
#include "kudu/consensus/log_reader.h"
#include "kudu/consensus/log_util.h"
#include "kudu/consensus/metadata.pb.h"
#include "kudu/consensus/opid.pb.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/stl_util.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/integration-tests/cluster_itest_util.h"
#include "kudu/integration-tests/cluster_verifier.h"
#include "kudu/mini-cluster/external_mini_cluster.h"
#include "kudu/rpc/rpc_controller.h"
#include "kudu/tablet/tablet.pb.h"
#include "kudu/tserver/tablet_server-test-base.h"
#include "kudu/tserver/tserver.pb.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/path_util.h"
#include "kudu/util/status.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/test_util.h"

using kudu::client::KuduClient;
using kudu::client::KuduDelete;
using kudu::client::KuduColumnSchema;
using kudu::client::KuduInsert;
using kudu::client::KuduSchema;
using kudu::client::KuduSchemaBuilder;
using kudu::client::KuduSession;
using kudu::client::KuduTable;
using kudu::client::KuduTableCreator;
using kudu::client::KuduUpdate;
using kudu::client::KuduUpsert;
using kudu::client::sp::shared_ptr;
using kudu::rpc::RpcController;
using kudu::tserver::NewScanRequestPB;
using kudu::tserver::ScanResponsePB;
using kudu::tserver::ScanRequestPB;
using std::string;
using std::unique_ptr;
using std::vector;
using strings::Substitute;

namespace kudu {

namespace itest {

static const char* const kTableName = "test-table";
static const int kNumTabletServers = 3;
static const int kNumRows = 200;

class AutoIncrementingItest : public KuduTest {
 public:
  void SetUp() override {
    KuduTest::SetUp();
  }

  // Create a table with a single range partition.
  Status CreateTableWithPartition() {
    KuduSchemaBuilder b;
    b.AddColumn("c0")->Type(KuduColumnSchema::INT32)->NotNull()->NonUniquePrimaryKey();
    b.AddColumn("c1")->Type(client::KuduColumnSchema::STRING)->NotNull();
    RETURN_NOT_OK(b.Build(&kudu_schema_));

    int lower_bound = 0;
    int upper_bound = 400;
    unique_ptr<KuduPartialRow> lower(kudu_schema_.NewRow());
    unique_ptr<KuduPartialRow> upper(kudu_schema_.NewRow());

    unique_ptr<KuduTableCreator> table_creator(client_->NewTableCreator());
    RETURN_NOT_OK(lower->SetInt32("c0", lower_bound));
    RETURN_NOT_OK(upper->SetInt32("c0", upper_bound));

    return(table_creator->table_name(kTableName)
           .schema(&kudu_schema_)
           .set_range_partition_columns({"c0"})
           .add_range_partition(lower.release(), upper.release())
           .num_replicas(3)
           .Create());
  }

  // Insert data into the above created table.
  Status InsertData(int start_c0_value, int end_c0_value, int sleep_millis = 0) {
    shared_ptr<KuduSession> session(client_->NewSession());
    RETURN_NOT_OK(client_->OpenTable(kTableName, &table_));
    for (int i = start_c0_value; i < end_c0_value; i++) {
      unique_ptr<KuduInsert> insert(table_->NewInsert());
      KuduPartialRow* row = insert->mutable_row();
      RETURN_NOT_OK(row->SetInt32("c0", i));
      RETURN_NOT_OK(row->SetString("c1", "string_val"));
      RETURN_NOT_OK(session->Apply(insert.release()));
      SleepFor(MonoDelta::FromMilliseconds(sleep_millis));
    }
    return Status::OK();
  }

  // Insert data into the above created table.
  Status UpdateData(int start_c0_value, int end_c0_value, int sleep_millis = 0,
                    const string& c1_val = "string_val") {
    shared_ptr<KuduSession> session(client_->NewSession());
        RETURN_NOT_OK(client_->OpenTable(kTableName, &table_));
    for (int i = start_c0_value; i < end_c0_value; i++) {
      unique_ptr<KuduUpdate> update(table_->NewUpdate());
      KuduPartialRow* row = update->mutable_row();
      RETURN_NOT_OK(row->SetInt32("c0", i));
      RETURN_NOT_OK(row->SetInt64(Schema::GetAutoIncrementingColumnName(), i + 1));
      RETURN_NOT_OK(row->SetString("c1", c1_val));
      RETURN_NOT_OK(session->Apply(update.release()));
      SleepFor(MonoDelta::FromMilliseconds(sleep_millis));
    }
    return Status::OK();
  }

  // Upsert data into the above created table.
  Status UpsertData(int start_c0_value, int end_c0_value, int sleep_millis = 0,
                    const string& c1_val = "string_val") {
    shared_ptr<KuduSession> session(client_->NewSession());
        RETURN_NOT_OK(client_->OpenTable(kTableName, &table_));
    for (int i = start_c0_value; i < end_c0_value; i++) {
      unique_ptr<KuduUpsert> upsert(table_->NewUpsert());
      KuduPartialRow* row = upsert->mutable_row();
      RETURN_NOT_OK(row->SetInt32("c0", i));
      RETURN_NOT_OK(row->SetInt64(Schema::GetAutoIncrementingColumnName(), i + 1));
      RETURN_NOT_OK(row->SetString("c1", c1_val));
      RETURN_NOT_OK(session->Apply(upsert.release()));
      SleepFor(MonoDelta::FromMilliseconds(sleep_millis));
    }
    return Status::OK();
  }

  // Delete row based on the row values passed.
  Status DeleteRow(int c0_val, int auto_incrementing_id) {
    shared_ptr<KuduSession> session = client_->NewSession();
    session->SetTimeoutMillis(15 * 1000);
    RETURN_NOT_OK(client_->OpenTable(kTableName, &table_));

    unique_ptr<KuduDelete> del(table_->NewDelete());
    auto* row = del->mutable_row();
    RETURN_NOT_OK(row->SetInt32(0, c0_val));
    RETURN_NOT_OK(row->SetInt64(1, auto_incrementing_id));
    RETURN_NOT_OK(session->Apply(del.release()));
    return Status::OK();
  }

  // Return a scan response from the tablet on the given tablet server.
  Status ScanTablet(int ts, const string& tablet_id, vector<string>* results) {
    ScanResponsePB resp;
    RpcController rpc;
    ScanRequestPB req;

    NewScanRequestPB* scan = req.mutable_new_scan_request();
    scan->set_tablet_id(tablet_id);
    scan->set_read_mode(READ_AT_SNAPSHOT);
    scan->set_order_mode(ORDERED);

    Schema schema = Schema({ ColumnSchema("c0", INT32),
                             ColumnSchemaBuilder()
                                 .name(Schema::GetAutoIncrementingColumnName())
                                 .auto_incrementing(true),
                             ColumnSchema("c1", STRING),
                           }, 2);
    RETURN_NOT_OK(SchemaToColumnPBs(schema, scan->mutable_projected_columns()));
    RETURN_NOT_OK(cluster_->tserver_proxy(ts)->Scan(req, &resp, &rpc));
    tserver::TabletServerTestBase::StringifyRowsFromResponse(schema, rpc, &resp, results);
    return Status::OK();
  }

  Status TestSetup(string* tablet_uuid) {
    cluster::ExternalMiniClusterOptions opts;
    // We ensure quick rolling and GC'ing of the wal segments and quick flushes to data.
    // This is to make sure that when we are bootstrapping, we are not looking at the
    // prior segments where the auto incrementing counter is present (INSERT ops).
    opts.extra_tserver_flags = {
        "--log_segment_size_bytes_for_tests=100",
        "--log_max_segments_to_retain=1",
        "--maintenance_manager_polling_interval_ms=10",
        "--maintenance_manager_num_threads=4",
        "--flush_threshold_secs=1",
        "--flush_threshold_mb=0",
        "--log_compression_codec=no_compression",
    };
    opts.num_tablet_servers = kNumTabletServers;
    cluster_.reset(new cluster::ExternalMiniCluster(std::move(opts)));
    RETURN_NOT_OK(cluster_->Start());
    RETURN_NOT_OK(cluster_->CreateClient(nullptr, &client_));

    // Create a table and insert data.
    RETURN_NOT_OK(CreateTableWithPartition());
    RETURN_NOT_OK(InsertData(0, kNumRows));

    // Get the tablet UUID.
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    RETURN_NOT_OK(cluster_->tserver_proxy(0)->ListTablets(req, &resp, &rpc));
    CHECK(resp.status_and_schema_size() == 1);
    *tablet_uuid = resp.status_and_schema(0).tablet_status().tablet_id();
    return Status::OK();
  }

  // Returns the index of the latest op received by any replica of the tablet.
  Status GetLastReceivedOpIndex(const string& tablet_id, int64_t* index) {
    std::unordered_map<string, itest::TServerDetails*> ts_map;
    ValueDeleter deleter(&ts_map);
    RETURN_NOT_OK(itest::CreateTabletServerMap(cluster_->master_proxy(),
                                               cluster_->messenger(), &ts_map));
    int64_t max_index = -1;
    for (const auto& [_, ts] : ts_map) {
      consensus::OpId op_id;
      RETURN_NOT_OK(itest::GetLastOpIdForReplica(tablet_id, ts, consensus::RECEIVED_OPID,
                                                 MonoDelta::FromSeconds(30), &op_id));
      max_index = std::max(max_index, op_id.index());
    }
    *index = max_index;
    return Status::OK();
  }

  // Information about the WAL of a tablet replica.
  struct WalInfo {
    // The smallest index of a REPLICATE entry, or -1 if there is none.
    int64_t min_replicate_index = -1;
    // Whether there is a REPLICATE entry without a matching COMMIT entry.
    bool has_uncommitted_replicates = false;
  };

  // Reads the WAL of the tablet replica on the given tablet server.
  // The WAL is read while the tablet server may be writing to or GCing it,
  // so this may fail spuriously; callers should retry.
  Status GetWalInfo(int ts_idx, const string& tablet_id, WalInfo* info) {
    const string wal_dir = JoinPathSegments(cluster_->tablet_server(ts_idx)->wal_dir(),
                                            Substitute("wals/$0", tablet_id));
    std::shared_ptr<log::LogReader> reader;
    RETURN_NOT_OK(log::LogReader::Open(env_, wal_dir, /*index*/nullptr, tablet_id,
                                       /*metric_entity*/nullptr, /*file_cache*/nullptr,
                                       &reader));
    log::SegmentSequence segments;
    reader->GetSegmentsSnapshot(&segments);
    std::set<int64_t> replicate_indexes;
    std::set<int64_t> commit_indexes;
    unique_ptr<log::LogEntryPB> entry;
    for (const auto& segment : segments) {
      log::LogEntryReader entry_reader(segment.get());
      while (true) {
        const Status s = entry_reader.ReadNextEntry(&entry);
        if (s.IsEndOfFile()) {
          break;
        }
        RETURN_NOT_OK(s);
        if (entry->type() == log::REPLICATE) {
          replicate_indexes.insert(entry->replicate().id().index());
        } else if (entry->type() == log::COMMIT) {
          commit_indexes.insert(entry->commit().commited_op_id().index());
        }
      }
    }
    WalInfo result;
    if (!replicate_indexes.empty()) {
      result.min_replicate_index = *replicate_indexes.begin();
    }
    for (const auto idx : replicate_indexes) {
      if (!ContainsKey(commit_indexes, idx)) {
        result.has_uncommitted_replicates = true;
        break;
      }
    }
    *info = result;
    return Status::OK();
  }

  // Waits until every REPLICATE entry in the WAL of the tablet replica on the
  // given tablet server has a matching COMMIT entry in the WAL.
  //
  // The tablet servers are stopped with SIGKILL. With the tiny WAL segments
  // and aggressive WAL GC of this test, a replica killed after its WAL was
  // GCed down to a REPLICATE entry, but before the matching COMMIT entry was
  // appended, has no COMMIT entry left in its WAL. Bootstrapping such a replica
  // fails with "Corruption: pending operations should start at first operation
  // after the committed operation (committed=0.0, first pending=...)".
  void WaitForWalQuiesced(int ts_idx, const string& tablet_id) {
    ASSERT_EVENTUALLY([&] {
      WalInfo info;
      ASSERT_OK(GetWalInfo(ts_idx, tablet_id, &info));
      ASSERT_FALSE(info.has_uncommitted_replicates)
          << Substitute("ts-$0: WAL has REPLICATE entries without COMMIT", ts_idx);
    });
  }

  // Waits until the WALs of all the replicas of the tablet no longer contain
  // any REPLICATE entry with index 'index' or lower, i.e. until the ops up to
  // 'index' are flushed and their WAL segments are GCed. Also waits for the
  // WALs to be quiesced (see WaitForWalQuiesced()). If 'expect_no_rows' is
  // true, also waits until a scan of each replica returns no rows.
  //
  // This doesn't wait for a particular number of WAL files: the segment with
  // the last REPLICATE entry is retained until a newer op is committed, and
  // so are all the segments after it, which may contain only COMMIT entries.
  // On a slow follower the COMMIT entries of the last ops may each end up in
  // their own segment (the test rolls segments after 100 bytes), so the number
  // of retained files varies.
  void WaitForWalsGCed(const string& tablet_id, int64_t index, bool expect_no_rows) {
    for (int i = 0; i < kNumTabletServers; i++) {
      ASSERT_EVENTUALLY([&] {
        WalInfo info;
        ASSERT_OK(GetWalInfo(i, tablet_id, &info));
        ASSERT_TRUE(info.min_replicate_index == -1 || info.min_replicate_index > index)
            << Substitute("ts-$0: min REPLICATE index in WAL: $1, waiting for > $2",
                          i, info.min_replicate_index, index);
        ASSERT_FALSE(info.has_uncommitted_replicates)
            << Substitute("ts-$0: WAL has REPLICATE entries without COMMIT", i);
        LOG(INFO) << Substitute("ts-$0: min REPLICATE index in WAL: $1 (last insert: $2)",
                                i, info.min_replicate_index, index);
        if (expect_no_rows) {
          vector<string> results;
          ASSERT_OK(ScanTablet(i, tablet_id, &results));
          ASSERT_TRUE(results.empty()) << Substitute("ts-$0: $1 rows", i, results.size());
        }
      });
    }
  }

  // Scans the tablet replica on the given tablet server, retrying on errors.
  // Right after a restart, a snapshot scan may fail with ServiceUnavailable
  // until the replica has heard from a stable leader.
  void ScanTabletEventually(int ts, const string& tablet_id, vector<string>* results) {
    ASSERT_EVENTUALLY([&] {
      results->clear();
      ASSERT_OK(ScanTablet(ts, tablet_id, results));
    });
  }

 protected:
  unique_ptr<cluster::ExternalMiniCluster> cluster_;
  KuduSchema kudu_schema_;
  shared_ptr<KuduClient> client_;
  shared_ptr<KuduTable> table_;
};

TEST_F(AutoIncrementingItest, BasicInserts) {
  cluster::ExternalMiniClusterOptions opts;
  opts.num_tablet_servers = kNumTabletServers;
  cluster_.reset(new cluster::ExternalMiniCluster(std::move(opts)));
  ASSERT_OK(cluster_->Start());
  ASSERT_OK(cluster_->CreateClient(nullptr, &client_));

  // Create a table and insert data.
  ASSERT_OK(CreateTableWithPartition());
  ASSERT_OK(InsertData(0, kNumRows));

  // Scan all the tablet replicas and validate the results.
  for (int j = 0; j < kNumTabletServers; j++) {
    auto server = cluster_->tserver_proxy(j);
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    ASSERT_OK(server->ListTablets(req, &resp, &rpc));
    ASSERT_EQ(1, resp.status_and_schema_size());
    vector<string> results;
    ASSERT_OK(ScanTablet(j, resp.status_and_schema(0).tablet_status().tablet_id(), &results));
    for (int i = 0; i < kNumRows; i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"string_val\")", i,
                           Schema::GetAutoIncrementingColumnName(), i + 1), results[i]);
    }
  }

  // Update column c1 with a new string and verify the data
  ASSERT_OK(UpdateData(0, kNumRows, 0, "val_string"));

  // Scan all the tablet replicas and validate the results.
  for (int j = 0; j < kNumTabletServers; j++) {
    auto server = cluster_->tserver_proxy(j);
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    ASSERT_OK(server->ListTablets(req, &resp, &rpc));
    ASSERT_EQ(1, resp.status_and_schema_size());
    vector<string> results;
    ASSERT_OK(ScanTablet(j, resp.status_and_schema(0).tablet_status().tablet_id(), &results));
    for (int i = 0; i < kNumRows; i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"val_string\")", i,
                           Schema::GetAutoIncrementingColumnName(), i + 1), results[i]);
    }
  }
}

TEST_F(AutoIncrementingItest, BasicUpserts) {
  cluster::ExternalMiniClusterOptions opts;
  opts.num_tablet_servers = kNumTabletServers;
  cluster_.reset(new cluster::ExternalMiniCluster(std::move(opts)));
  ASSERT_OK(cluster_->Start());
  ASSERT_OK(cluster_->CreateClient(nullptr, &client_));

  // Create a table and upsert data. These will be inserts as there is no data present.
  ASSERT_OK(CreateTableWithPartition());
  ASSERT_OK(UpsertData(0, kNumRows));

  // Scan all the tablet replicas and validate the results.
  for (int j = 0; j < kNumTabletServers; j++) {
    auto server = cluster_->tserver_proxy(j);
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    ASSERT_OK(server->ListTablets(req, &resp, &rpc));
    ASSERT_EQ(1, resp.status_and_schema_size());
    vector<string> results;
    ASSERT_OK(ScanTablet(j, resp.status_and_schema(0).tablet_status().tablet_id(), &results));
    for (int i = 0; i < kNumRows; i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"string_val\")", i,
                           Schema::GetAutoIncrementingColumnName(), i + 1), results[i]);
    }
  }

  // Upsert data to the same rows written above but with a different c1 column value.
  ASSERT_OK(UpsertData(0, kNumRows, 0, "val_string"));
  // Scan all the tablet replicas and validate the results.
  for (int j = 0; j < kNumTabletServers; j++) {
    auto server = cluster_->tserver_proxy(j);
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    ASSERT_OK(server->ListTablets(req, &resp, &rpc));
    ASSERT_EQ(1, resp.status_and_schema_size());
    vector<string> results;
    ASSERT_OK(ScanTablet(j, resp.status_and_schema(0).tablet_status().tablet_id(), &results));
    for (int i = 0; i < kNumRows; i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"val_string\")", i,
                           Schema::GetAutoIncrementingColumnName(), i + 1), results[i]);
    }
  }
}

TEST_F(AutoIncrementingItest, TestNegatives) {
  cluster::ExternalMiniClusterOptions opts;
  opts.num_tablet_servers = kNumTabletServers;
  cluster_.reset(new cluster::ExternalMiniCluster(std::move(opts)));
  ASSERT_OK(cluster_->Start());
  ASSERT_OK(cluster_->CreateClient(nullptr, &client_));

  // Create a table and insert data with auto-incrementing column value present.
  ASSERT_OK(CreateTableWithPartition());
  shared_ptr<KuduSession> session(client_->NewSession());
  ASSERT_OK(client_->OpenTable(kTableName, &table_));
  unique_ptr<KuduInsert> insert(table_->NewInsert());
  KuduPartialRow* row = insert->mutable_row();
  ASSERT_OK(row->SetInt32("c0", 1));
  ASSERT_OK(row->SetInt64("auto_incrementing_id", 1));
  ASSERT_OK(row->SetString("c1", "string_val"));
  Status s = session->Apply(insert.release());
  ASSERT_TRUE(s.IsInvalidArgument()) << s.ToString();
  ASSERT_STR_CONTAINS(s.ToString(), "Auto-Incrementing column should not be specified");
}

TEST_F(AutoIncrementingItest, BootstrapWithNoWals) {
  string tablet_uuid;
  ASSERT_OK(TestSetup(&tablet_uuid));
  int64_t last_insert_index;
  ASSERT_OK(GetLastReceivedOpIndex(tablet_uuid, &last_insert_index));

  // Delete the first 100 rows to make sure at least latest 2 wals
  // are not insert operations.
  for (int i = 0; i < 100; i++) {
    ASSERT_OK(DeleteRow(i, i + 1));
  }

  // Ensure the wals with the insert operations are GC'd in all the tablet servers.
  NO_FATALS(WaitForWalsGCed(tablet_uuid, last_insert_index, /*expect_no_rows=*/false));

  // Restart the cluster.
  cluster_->Shutdown();
  ASSERT_OK(cluster_->Restart());
  // Ensure that the tablet is running and leader elected.
  ASSERT_EVENTUALLY([&] { ASSERT_OK(ClusterVerifier(cluster_.get()).RunKsck()); });

  // Insert new data and validate the auto incrementing column values.
  ASSERT_OK(InsertData(kNumRows, kNumRows * 2));
  // Wait for all the replicas to converge.
  NO_FATALS(ClusterVerifier(cluster_.get()).CheckCluster());
  for (int j = 0; j < kNumTabletServers; j++) {
    vector<string> results;
    NO_FATALS(ScanTabletEventually(j, tablet_uuid, &results));
    LOG(INFO) << "Results size: " << results.size();
    for (int i = 0; i < results.size(); i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"string_val\")", i + 100,
                           Schema::GetAutoIncrementingColumnName(), i + 100 + 1), results[i]);
    }
  }
}

TEST_F(AutoIncrementingItest, BootstrapNoWalsNoData) {
  string tablet_uuid;
  ASSERT_OK(TestSetup(&tablet_uuid));
  int64_t last_insert_index;
  ASSERT_OK(GetLastReceivedOpIndex(tablet_uuid, &last_insert_index));

  // Delete all the rows.
  for (int i = 0; i < kNumRows; i++) {
    ASSERT_OK(DeleteRow(i, i + 1));
  }

  // Ensure the wals with the insert operations are GC'd in all the tablet
  // servers and there are no rows present.
  NO_FATALS(WaitForWalsGCed(tablet_uuid, last_insert_index, /*expect_no_rows=*/true));

  // Restart the cluster.
  cluster_->Shutdown();
  ASSERT_OK(cluster_->Restart());

  // There could still be a WAL entry with a DELETE OP which is not persisted to the data.
  // directory. This might cause the auto incrementing counter to be not set to 0 when fetching
  // from the data directories. We restart servers to force elections which in turn
  // writes more WAL entries which causes these flushes.
  for (int i = 0; i < kNumTabletServers; i++) {
    // Wait for the previous restart to settle and for the WAL to be quiesced
    // before killing the tablet server (see WaitForWalQuiesced()).
    ASSERT_EVENTUALLY([&] { ASSERT_OK(ClusterVerifier(cluster_.get()).RunKsck()); });
    NO_FATALS(WaitForWalQuiesced(i, tablet_uuid));
    cluster_->tablet_server(i)->Shutdown();
    ASSERT_OK(cluster_->tablet_server(i)->Restart());
  }
  // Ensure that the tablet is running and leader elected.
  ASSERT_EVENTUALLY([&] { ASSERT_OK(ClusterVerifier(cluster_.get()).RunKsck()); });

  // Insert new data and verify auto_incrementing_id starts from 1.
  ASSERT_OK(InsertData(kNumRows, kNumRows * 2));
  // Wait for all the replicas to converge.
  NO_FATALS(ClusterVerifier(cluster_.get()).CheckCluster());
  for (int j = 0; j < kNumTabletServers; j++) {
    vector<string> results;
    NO_FATALS(ScanTabletEventually(j, tablet_uuid, &results));
    ASSERT_EQ(kNumRows, results.size());
    for (int i = 0; i < results.size(); i++) {
      ASSERT_EQ(Substitute("(int32 c0=$0, int64 $1=$2, string c1=\"string_val\")", i + kNumRows,
                           Schema::GetAutoIncrementingColumnName(), i + 1), results[i]);
    }
  }
}

TEST_F(AutoIncrementingItest, BootstrapWalsDiverge) {
  cluster::ExternalMiniClusterOptions opts;
  opts.num_tablet_servers = kNumTabletServers;
  cluster_.reset(new cluster::ExternalMiniCluster(std::move(opts)));
  ASSERT_OK(cluster_->Start());
  ASSERT_OK(cluster_->CreateClient(nullptr, &client_));

  // Create a table.
  ASSERT_OK(CreateTableWithPartition());

  // Get the tablet server hosting the leader replica.
  int leader_ts_index = -1;
  string tablet_uuid;
  for (int i = 0; i < kNumTabletServers; i++) {
    rpc::RpcController rpc;
    tserver::ListTabletsRequestPB req;
    tserver::ListTabletsResponsePB resp;
    ASSERT_OK(cluster_->tserver_proxy(i)->ListTablets(req, &resp, &rpc));
    ASSERT_EQ(1, resp.status_and_schema_size());
    if (tablet_uuid.empty()) {
      tablet_uuid = resp.status_and_schema(0).tablet_status().tablet_id();
    }
    if (resp.status_and_schema(0).role() == consensus::RaftPeerPB::LEADER) {
      leader_ts_index = i;
      break;
    }
  }
  ASSERT_NE(-1, leader_ts_index);

  // Shutdown the tablet servers in a separate thread but sleep for 100ms
  // to ensure there is data being written to the server.
  std::thread shutdown_thread([&]() {
    // Ensure at least a couple of rows are attempted to be
    // written before shutting down.
    SleepFor(MonoDelta::FromMilliseconds(100));
    // Shutdown the tablet servers hosting followers while the data is still being written.
    for (int i = 0; i < kNumTabletServers; i++) {
      if (i != leader_ts_index) {
        cluster_->tablet_server(i)->Shutdown();
      }
    }
  });
  // Sleep between each write for less than Raft heartbeat interval.
  // This is to ensure we won't write all the data before the servers are
  // shutdown and we would have at least a few WAL non-committed replicate ops.
  Status s = InsertData(0, kNumRows, 5);
  shutdown_thread.join();
  ASSERT_TRUE(!s.ok());

  // Write 200 rows at the rate of 1 row every 5ms which are sent to the leader replica. After
  // 100ms of starting to insert data, we shutdown the followers and at this point the write
  // request is expected to 900ms more. Since the leader would mark the followers as
  // unavailable after 3 lost heartbeats (1500ms), there will for sure be a situation where the
  // leader has sent a write op and hasn't gotten the response from majority-1 number of
  // followers. In this case the write op is not marked committed in the leader replica. All
  // the writes including this are considered failed.
  cluster_->tablet_server(leader_ts_index)->Shutdown();
  for (int i = 0; i < kNumTabletServers; i++) {
    if (i != leader_ts_index) {
      ASSERT_OK(cluster_->tablet_server(i)->Restart());
    }
  }

  // Insert more data.
  ASSERT_OK(InsertData(kNumRows, kNumRows * 2));

  // Start back the tablet server and ensure all the replicas contain the same data.
  ASSERT_OK(cluster_->tablet_server(leader_ts_index)->Restart());
  // Wait for all the replicas to converge.
  NO_FATALS(ClusterVerifier(cluster_.get()).CheckCluster());
  vector<vector<string>> results;
  for (int i = 0; i < kNumTabletServers; i++) {
    vector<string> result;
    ASSERT_OK(ScanTablet(i, tablet_uuid, &result));
    results.emplace_back(result);
  }
  ASSERT_EQ(kNumTabletServers, results.size());
  for (int i = 0; i < kNumTabletServers - 1; i++) {
    ASSERT_EQ(results[i].size(), results[i + 1].size());
    for (int k = 0; k < results[i].size(); k++) {
      ASSERT_EQ(results[i][k], results[i + 1][k]);
    }
  }
}
} // namespace itest
} // namespace kudu
