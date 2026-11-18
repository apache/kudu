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
#include "kudu/master/auto_leader_rebalancer.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <iostream>
#include <map>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gflags/gflags_declare.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "kudu/client/client.h"
#include "kudu/client/schema.h"
#include "kudu/common/partial_row.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/consensus.proxy.h"// IWYU pragma: keep
#include "kudu/consensus/raft_consensus.h"
#include "kudu/gutil/basictypes.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/integration-tests/test_workload.h"
#include "kudu/master/catalog_manager.h"
#include "kudu/master/master.h"
#include "kudu/master/master.pb.h"
#include "kudu/master/mini_master.h"
#include "kudu/master/sys_catalog.h"
#include "kudu/master/ts_descriptor.h"
#include "kudu/master/ts_manager.h"
#include "kudu/mini-cluster/internal_mini_cluster.h"
#include "kudu/rpc/rpc_controller.h"
#include "kudu/tablet/tablet_replica.h"
#include "kudu/tserver/mini_tablet_server.h"
#include "kudu/tserver/tserver_service.proxy.h" // IWYU pragma: keep
#include "kudu/util/cow_object.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/status.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/test_util.h"

namespace kudu {
namespace master {
class AutoRebalancerTask;
}  // namespace master
}  // namespace kudu

using kudu::client::KuduTable;
using kudu::cluster::InternalMiniCluster;
using kudu::cluster::InternalMiniClusterOptions;
using kudu::tserver::MiniTabletServer;
using kudu::consensus::LeaderStepDownRequestPB;
using kudu::consensus::LeaderStepDownResponsePB;
using kudu::rpc::RpcController;
using std::string;
using std::unique_ptr;
using kudu::client::sp::shared_ptr;
using std::vector;

DECLARE_bool(auto_leader_rebalancing_enabled);
DECLARE_bool(auto_rebalancing_enabled);
DECLARE_bool(leader_rebalancing_ignore_soft_deleted_tables);
DECLARE_double(leader_failure_max_missed_heartbeat_periods);
DECLARE_int32(heartbeat_interval_ms);
DECLARE_int32(rpc_negotiation_inject_delay_ms);
DECLARE_int32(tablet_bootstrap_inject_latency_ms);
DECLARE_uint32(auto_leader_rebalancing_interval_seconds);
DECLARE_uint32(auto_rebalancing_interval_seconds);
DECLARE_uint32(auto_rebalancing_max_moves_per_server);
DECLARE_uint32(auto_rebalancing_wait_for_replica_moves_seconds);
DECLARE_uint32(leader_rebalancing_max_moves_per_round);
DECLARE_bool(auto_leader_rebalancing_fail_moves_for_test);

METRIC_DECLARE_counter(auto_leader_rebalancer_moves_scheduled);
METRIC_DECLARE_counter(auto_leader_rebalancer_moves_completed);
METRIC_DECLARE_counter(auto_leader_rebalancer_moves_failed);
METRIC_DECLARE_counter(auto_leader_rebalancer_rounds_completed);
METRIC_DECLARE_counter(auto_leader_rebalancer_global_pass_skipped);
METRIC_DECLARE_counter(auto_leader_rebalancer_task_errors);

namespace kudu {
namespace master {

enum class BalanceThreadType { REPLICA_REBALANCE, LEADER_REBALANCE };

class LeaderRebalancerTest : public KuduTest {
 public:
  // The leader rebalancer thread reads its flags while the cluster runs, so
  // tests that need it on must say so here rather than flip the flag later.
  Status CreateAndStartCluster(bool enable_leader_rebalancing = false) {
    // Disable replica rebalancing, we'll do it manually
    FLAGS_auto_rebalancing_enabled = true;
    FLAGS_auto_rebalancing_interval_seconds = 1;                // Shorten for testing.
    FLAGS_auto_rebalancing_wait_for_replica_moves_seconds = 0;  // Shorten for testing.
    // The replica rebalancer enforces this cap per batch. The default of 1
    // is too slow for tests that wait for replicas to move onto a new tserver.
    FLAGS_auto_rebalancing_max_moves_per_server = 5;
    // Leader rebalancing is off unless asked for; most tests drive it manually.
    FLAGS_auto_leader_rebalancing_enabled = enable_leader_rebalancing;
    cluster_.reset(new InternalMiniCluster(env_, cluster_opts_));
    return cluster_->Start();
  }

  void CreateWorkloadTable(int num_tablets, int num_replicas) {
    workload_.reset(new TestWorkload(cluster_.get()));
    workload_->set_num_tablets(num_tablets);
    workload_->set_num_replicas(num_replicas);
    workload_->Setup();
  }

  void TearDown() override {
    if (cluster_) {
      cluster_->Shutdown();
    }
    FLAGS_auto_leader_rebalancing_fail_moves_for_test = false;
    FLAGS_rpc_negotiation_inject_delay_ms = 0;
    FLAGS_tablet_bootstrap_inject_latency_ms = 0;
    KuduTest::TearDown();
  }

  // Starts creating a single-tablet RF=3 table without waiting for it, so its
  // tablet can still be in CREATING while the test looks at it.
  static void StartCreatingTable(const string& name, client::KuduClient* client) {
    client::KuduSchema schema;
    client::KuduSchemaBuilder b;
    b.AddColumn("key")->Type(client::KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
    ASSERT_OK(b.Build(&schema));
    unique_ptr<client::KuduTableCreator> creator(client->NewTableCreator());
    ASSERT_OK(creator->table_name(name)
                  .schema(&schema)
                  .set_range_partition_columns({ "key" })
                  .num_replicas(3)
                  .wait(false)
                  .Create());
  }

  // Waits for 'name' to show up in the leader master's catalog and returns
  // its only tablet.
  void GetOnlyTablet(const string& name, scoped_refptr<TabletInfo>* tablet) {
    master::CatalogManager* catalog_manager =
        cluster_->mini_master()->master()->catalog_manager();
    ASSERT_EVENTUALLY([&] {
      scoped_refptr<TableInfo> table;
      {
        CatalogManager::ScopedLeaderSharedLock l(catalog_manager);
        ASSERT_OK(l.first_failed_status());
        catalog_manager->GetTableInfoByName(name, &table);
      }
      ASSERT_NE(nullptr, table.get());
      vector<scoped_refptr<TabletInfo>> tablets;
      table->GetAllTablets(&tablets);
      ASSERT_EQ(1, tablets.size());
      *tablet = tablets[0];
    });
  }

  static bool IsRunning(const scoped_refptr<TabletInfo>& tablet) {
    TabletMetadataLock l(tablet.get(), LockMode::READ);
    return l.data().is_running();
  }

  std::string table_name() { return workload_->table_name(); }

  // Exposes the task's private test counters (the fixture is a friend of the
  // task, individual TEST_F bodies are not).
  int MovesScheduledThisRoundForTest() {
    return cluster_->mini_master()->master()->catalog_manager()
        ->auto_leader_rebalancer()->moves_scheduled_this_round_for_test_;
  }

  // Counts only the passes that got past the leadership check.
  int NumLoopIterations() {
    return cluster_->mini_master()->master()->catalog_manager()
        ->auto_leader_rebalancer()->number_of_loop_iterations_for_test_;
  }

  Status RunLeaderRebalanceForTable(
      const scoped_refptr<TableInfo>& table_info,
      const vector<string>& tserver_uuids,
      std::unordered_map<string, int>* global_leader_count) {
    master::Master* master = cluster_->mini_master()->master();
    return master->catalog_manager()->auto_leader_rebalancer()
        ->RunLeaderRebalanceForTable(table_info, tserver_uuids, {}, global_leader_count);
  }

  Status CheckLeaderBalance() {
    return CheckLeaderBalance(table_name());
  }

  // Plans 'name' in TEST mode: OK if its leaders are balanced, IllegalState if
  // it wants a leader transfer.
  Status CheckLeaderBalance(const string& name) {
    // Leader master
    master::Master* master = cluster_->mini_master()->master();
    master::CatalogManager* catalog_manager = master->catalog_manager();
    scoped_refptr<master::TableInfo> table_info;
    {
      CatalogManager::ScopedLeaderSharedLock leaderlock(catalog_manager);
      catalog_manager->GetTableInfoByName(name, &table_info);
    }

    TSDescriptorVector descriptors;
    master->ts_manager()->GetAllDescriptors(&descriptors);

    std::vector<std::string> tserver_uuids;
    for (const auto& e : descriptors) {
      if (e->PresumedDead()) {
        continue;
      }
      tserver_uuids.emplace_back(e->permanent_uuid());
    }

    return catalog_manager->auto_leader_rebalancer()->RunLeaderRebalanceForTable(
        table_info, tserver_uuids, {}, nullptr, AutoLeaderRebalancerTask::ExecuteMode::TEST);
  }

  // Get the leader numbers of each tablet server.
  Status GetLeaderDistribution(std::map<string, int32_t>* leader_map,
                             const string& table_name) {
    leader_map->clear();
    shared_ptr<KuduTable> table;
    RETURN_NOT_OK(workload_->client()->OpenTable(table_name, &table));

    scoped_refptr<TableInfo> table_info;
    master::Master* master = cluster_->mini_master()->master();
    master::CatalogManager* catalog_manager = master->catalog_manager();
    {
      CatalogManager::ScopedLeaderSharedLock leaderlock(catalog_manager);
      RETURN_NOT_OK(catalog_manager->GetTableInfo(table->id(), &table_info));
    }
    std::vector<string> leader_list;
    for (const auto& tablet : table_info->tablet_map()) {
      client::KuduTablet* ptr;
      RETURN_NOT_OK(workload_->client()->GetTablet(tablet.second->id(), &ptr));
      unique_ptr<client::KuduTablet> tablet_ptr(ptr);
      for (const auto* replica : tablet_ptr->replicas()) {
        if (replica->is_leader()) {
          leader_list.push_back(replica->ts().uuid());
        }
      }
    }
    TSDescriptorVector descriptors;
    master->ts_manager()->GetAllDescriptors(&descriptors);
    for (const auto& e : descriptors) {
      if (e->PresumedDead()) {
        continue;
      }
      leader_map->emplace(e->permanent_uuid(), count(
          leader_list.begin(), leader_list.end(), e->permanent_uuid()));
    }

    return Status::OK();
  }

  // Make the leader distribution as the vector passed in.
  Status MakeLeaderDistribution(std::vector<int32_t> leader_distribution,
                                const string table_name) {
    master::Master* master = cluster_->mini_master()->master();
    TSDescriptorVector descriptors;
    master->ts_manager()->GetAllDescriptors(&descriptors);
    if (descriptors.size() != leader_distribution.size()) {
      return Status::IllegalState("The size of leader distribution vector should "
                                  "be the number of tablet servers.");
    }

    scoped_refptr<TableInfo> table;
    master::CatalogManager* catalog_manager = master->catalog_manager();
    {
      CatalogManager::ScopedLeaderSharedLock leaderlock(catalog_manager);
      catalog_manager->GetTableInfoByName(table_name, &table);
    }

    if (std::accumulate(leader_distribution.begin(), leader_distribution.end(), 0) !=
        table->num_tablets()) {
      return Status::IllegalState("The sum of leader distribution should "
                                  "be the tablet number of the table.");
    }

    int32_t index = 0;
    int32_t tmp_distribution = 0;
    // Skip any leading tablet servers that should hold no leaders.
    while (index < static_cast<int32_t>(leader_distribution.size()) &&
           leader_distribution.at(index) == 0) {
      index++;
    }
    MiniTabletServer* tserver = cluster_->mini_tablet_server(index);
    for (const auto& tablet : table->tablet_map()) {
      if (tmp_distribution >= leader_distribution.at(index)) {
        // Advance to the next tablet server that should hold at least one
        // leader, skipping any that should hold none. This lets the
        // distribution vector contain interior zeros (e.g. {1, 0, 1}).
        do {
          index++;
        } while (index < static_cast<int32_t>(leader_distribution.size()) &&
                 leader_distribution.at(index) == 0);
        tmp_distribution = 0;
        tserver = cluster_->mini_tablet_server(index);
      }
      unique_ptr<client::KuduTablet> tablet_copy;
      {
        client::KuduTablet* ptr;
        RETURN_NOT_OK(workload_->client()->GetTablet(tablet.second->id(), &ptr));
        tablet_copy.reset(ptr);
      }
      for (const auto* replica: tablet_copy->replicas()) {
        if (replica->is_leader()) {
          if (replica->ts().uuid() == tserver->uuid()) {
            break;
          }
          LeaderStepDownRequestPB req;
          req.set_dest_uuid(replica->ts().uuid());
          req.set_tablet_id(tablet.second->id());
          req.set_new_leader_uuid(tserver->uuid());
          req.set_mode(consensus::GRACEFUL);
          LeaderStepDownResponsePB resp;
          RpcController rpc;
          RETURN_NOT_OK(cluster_->tserver_consensus_proxy(cluster_
                        ->tablet_server_index_by_uuid(replica->ts().uuid()))
                        ->LeaderStepDown(req, &resp, &rpc));
          break;
        }
      }
      tmp_distribution++;
    }
    return Status::OK();
  }

  // Creates 'num_tables' single-tablet RF=3 tables (named '<table_prefix><i>')
  // and forces every leader onto ts0, so all leaders pile up on a single
  // tserver. Each single-tablet table is balanced on its own (one leader equals
  // the per-table target), so only the global pass can fix the cross-table skew.
  // Appends the created table names to 'table_names' and returns once every
  // leader is on ts0.
  void CreateSingleTabletTablesOnTs0(int num_tables,
                                     const string& table_prefix,
                                     vector<string>* table_names) {
    const int num_tservers = cluster_->num_tablet_servers();
    vector<int32_t> leader_distribution(num_tservers, 0);
    leader_distribution[0] = 1;
    vector<string> new_tables;
    for (int i = 0; i < num_tables; i++) {
      const string name = strings::Substitute("$0$1", table_prefix, i);
      new_tables.emplace_back(name);
      workload_.reset(new TestWorkload(cluster_.get()));
      workload_->set_table_name(name);
      workload_->set_num_tablets(1);
      workload_->set_num_replicas(3);
      workload_->Setup();
    }

    // A graceful transfer gives up quietly if ts0 doesn't catch up within one
    // election timeout, which can happen under TSAN. A spurious election can
    // also move a leader off ts0 afterwards. So keep asking until all the
    // leaders are there. Asking again is harmless: tablets already led by ts0
    // are skipped, and a request that hits a busy or stale leader is refused.
    const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
    AssertEventually([&] {
      for (const auto& name : new_tables) {
        ASSERT_OK(MakeLeaderDistribution(leader_distribution, name));
      }
      std::map<string, int32_t> totals;
      ASSERT_OK(GlobalLeaderDistribution(new_tables, &totals));
      ASSERT_EQ(num_tables, totals.at(ts0_uuid));
    }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
    NO_PENDING_FATALS();
    table_names->insert(table_names->end(), new_tables.begin(), new_tables.end());
  }

  // Number of leader transfers the last rebalancer round scheduled.
  int MovesScheduledLastRound() {
    return cluster_->mini_master()->master()->catalog_manager()
        ->auto_leader_rebalancer()->moves_scheduled_this_round_for_test_.load();
  }

  // Creates 'num_tables' RF=3 tables named '<table_prefix><i>', each seeded with
  // 'distribution' leaders per tserver, and waits until leadership has settled
  // and every table wants a transfer. Appends the table names to 'table_names'.
  void CreateSkewedTables(int num_tables,
                          const string& table_prefix,
                          const vector<int32_t>& distribution,
                          vector<string>* table_names) {
    const int num_tablets = std::accumulate(distribution.begin(), distribution.end(), 0);
    for (int i = 0; i < num_tables; i++) {
      table_names->emplace_back(strings::Substitute("$0$1", table_prefix, i));
      workload_.reset(new TestWorkload(cluster_.get()));
      workload_->set_table_name(table_names->back());
      workload_->set_num_tablets(num_tablets);
      workload_->set_num_replicas(3);
      workload_->Setup();
      ASSERT_OK(MakeLeaderDistribution(distribution, table_names->back()));
    }

    AssertEventually([&] {
      for (const auto& name : *table_names) {
        std::map<string, int32_t> leader_map;
        ASSERT_OK(GetLeaderDistribution(&leader_map, name));
        for (int i = 0; i < distribution.size(); i++) {
          ASSERT_EQ(distribution[i],
                    leader_map.at(cluster_->mini_tablet_server(i)->uuid())) << name;
        }
        const Status s = CheckLeaderBalance(name);
        ASSERT_TRUE(s.IsIllegalState()) << name << ": " << s.ToString();
      }
    }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
    NO_PENDING_FATALS();
  }

  // Runs one full rebalancer round and returns how many transfers it scheduled.
  void RunRoundAndCountScheduledMoves(int64_t* scheduled) {
    const int64_t before = GetLeaderMasterCounterValue(
        &METRIC_auto_leader_rebalancer_moves_scheduled);
    ASSERT_OK(cluster_->mini_master()->master()->catalog_manager()
        ->auto_leader_rebalancer()->RunLeaderRebalancer());
    *scheduled = GetLeaderMasterCounterValue(
        &METRIC_auto_leader_rebalancer_moves_scheduled) - before;
  }

  // Returns the current value of a server-scoped counter on the leader master.
  // Instantiate() is idempotent: it returns the existing counter registered by
  // the AutoLeaderRebalancerTask constructor rather than a fresh zero one.
  int64_t GetLeaderMasterCounterValue(CounterPrototype* prototype) const {
    return prototype->Instantiate(
        cluster_->mini_master()->master()->metric_entity())->value();
  }

  // Sums each tserver's leader count across all of 'table_names'.
  Status GlobalLeaderDistribution(const vector<string>& table_names,
                                  std::map<string, int32_t>* totals) {
    totals->clear();
    for (const auto& name : table_names) {
      std::map<string, int32_t> dist;
      RETURN_NOT_OK(GetLeaderDistribution(&dist, name));
      for (const auto& [uuid, count] : dist) {
        (*totals)[uuid] += count;
      }
    }
    return Status::OK();
  }

  // Creates 'num_tables' single-tablet tables with every leader on ts0, then
  // runs the full rebalancer repeatedly until the leaders are spread within
  // floor/ceil of the average across all tservers.
  void CheckGlobalLeaderBalanceConverges(int num_tables, const string& table_prefix) {
    const int num_tservers = cluster_->num_tablet_servers();

    vector<string> table_names;
    NO_FATALS(CreateSingleTabletTablesOnTs0(num_tables, table_prefix, &table_names));

    using LeaderMap = std::map<string, int32_t>;
    master::Master* master = cluster_->mini_master()->master();
    master::AutoLeaderRebalancerTask* leader_rebalancer =
        master->catalog_manager()->auto_leader_rebalancer();

    // Run the full rebalancer (per-table loop followed by the global pass) a few
    // times, letting the transfers settle between rounds, until every tserver
    // holds floor or ceil of the average.
    constexpr const int32_t kRetries = 10;
    const double expected_leader_num = static_cast<double>(num_tables) / num_tservers;
    LeaderMap totals;
    for (int i = 0; i < kRetries; i++) {
      SCOPED_TRACE(strings::Substitute("try $0", i));
      ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
      SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
      ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
      bool balanced = true;
      for (const auto& entry : totals) {
        if (entry.second < std::floor(expected_leader_num) ||
            entry.second > std::ceil(expected_leader_num)) {
          balanced = false;
          break;
        }
      }
      if (balanced) {
        break;
      }
    }

    ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
    for (const auto& [uuid, count] : totals) {
      ASSERT_GE(count, std::floor(expected_leader_num)) << uuid;
      ASSERT_LE(count, std::ceil(expected_leader_num)) << uuid;
    }
  }

  // Repeatedly run leader rebalancing until the current workload table's
  // leaders are balanced. The cluster churns under TSAN (natural elections plus
  // any in flight replica moves), so a fixed retry count is racy; retry over a
  // generous, TSAN aware time budget instead.
  void RunUntilLeaderBalanced() {
    master::AutoLeaderRebalancerTask* leader_rebalancer =
        cluster_->mini_master()->master()->catalog_manager()->auto_leader_rebalancer();
    AssertEventually([&] {
      ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
      SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
      ASSERT_OK(CheckLeaderBalance());
    }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
    NO_PENDING_FATALS();
  }

 protected:
  static constexpr int kLeaderBalanceTimeoutSeconds =
#ifdef THREAD_SANITIZER
      180;
#else
      60;
#endif

  unique_ptr<InternalMiniCluster> cluster_;
  InternalMiniClusterOptions cluster_opts_;
  unique_ptr<TestWorkload> workload_;
};

// Verify if the leader rebalancing is able to balance the leaders in various
// workloads.
// We need to make sure that the function RunLeaderRebalanceForTable is
// correct. After that we could use it to check leader balance by passing
// TEST mode.
TEST_F(LeaderRebalancerTest, FunctionalTestForDivided) {
  const int kNumTServers = 3;
  const int kNumTablets = 9;
  cluster_opts_.num_tablet_servers = kNumTServers;

  ASSERT_OK(CreateAndStartCluster());
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Simulate the leader distribution.
  std::vector<int32_t> leader_distribution = {4, 4, 1};
  ASSERT_OK(MakeLeaderDistribution(leader_distribution, table_name()));

  SleepFor(MonoDelta::FromMilliseconds(3000));
  std::map<string, int32_t> leader_map;
  ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
  LOG(INFO) << "The leader distribution is " << '\n';
  for (const auto& leader : leader_map) {
    std::cout << leader.first << "  " << leader.second << '\n';
  }

  // Rebalance until the leaders are evenly distributed. CheckLeaderBalance
  // (used inside the helper) enforces the same floor(avg)/ceil(avg) invariant,
  // where avg is (tablet num) / (tablet server num).
  RunUntilLeaderBalanced();

  // Try a different starting leader distribution and rebalance again.
  std::vector<int32_t> leader_distribution2 = {0, 8, 1};
  ASSERT_OK(MakeLeaderDistribution(leader_distribution2, table_name()));
  SleepFor(MonoDelta::FromMilliseconds(3000));
  RunUntilLeaderBalanced();
}

TEST_F(LeaderRebalancerTest, FunctionalTestForNotDivided) {
  const int kNumTServers = 3;
  const int kNumTablets = 10;
  cluster_opts_.num_tablet_servers = kNumTServers;

  ASSERT_OK(CreateAndStartCluster());
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Simulate the leader distribution.
  std::vector<int32_t> leader_distribution = {5, 4, 1};
  ASSERT_OK(MakeLeaderDistribution(leader_distribution, table_name()));

  SleepFor(MonoDelta::FromMilliseconds(3000));
  std::map<string, int32_t> leader_map;
  ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
  LOG(INFO) << "The leader distribution is " << '\n';
  for (const auto& leader : leader_map) {
    std::cout << leader.first << "  " << leader.second << '\n';
  }

  // Rebalance until the leaders are evenly distributed. CheckLeaderBalance
  // (used inside the helper) enforces the same floor(avg)/ceil(avg) invariant,
  // where avg is (tablet num) / (tablet server num).
  RunUntilLeaderBalanced();

  // Try a different starting leader distribution and rebalance again.
  std::vector<int32_t> leader_distribution2 = {8, 1, 1};
  ASSERT_OK(MakeLeaderDistribution(leader_distribution2, table_name()));
  SleepFor(MonoDelta::FromMilliseconds(3000));
  RunUntilLeaderBalanced();
}

// A single failed leader step-down RPC must not abort the whole rebalancing
// pass. With every step-down forced to fail, the rebalancer should still
// schedule the moves and return OK (before it was best-effort it returned the
// RPC error and skipped the rest of the round).
TEST_F(LeaderRebalancerTest, TestStepDownFailureDoesNotAbortPass) {
  const int kNumTServers = 3;
  const int kNumTablets = 6;
  cluster_opts_.num_tablet_servers = kNumTServers;
  ASSERT_OK(CreateAndStartCluster());
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Pile every leader onto ts0 so the rebalancer has transfers to schedule.
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  ASSERT_OK(MakeLeaderDistribution({kNumTablets, 0, 0}, table_name()));
  std::map<string, int32_t> leader_map;
  ASSERT_EVENTUALLY([&] {
    ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
    // Over the per-tserver target, so moves will be scheduled.
    ASSERT_GT(leader_map[ts0_uuid], kNumTablets / kNumTServers);
  });

  master::AutoLeaderRebalancerTask* leader_rebalancer =
      cluster_->mini_master()->master()->catalog_manager()->auto_leader_rebalancer();

  // Force every step-down RPC to fail. The pass must treat each failure as
  // best-effort and still return OK instead of aborting the round.
  FLAGS_auto_leader_rebalancing_fail_moves_for_test = true;
  ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());

  // The failure path was actually exercised: moves were scheduled (and all
  // failed), yet the pass still succeeded.
  ASSERT_GT(MovesScheduledThisRoundForTest(), 0);
}

// Create a cluster, and create a table,
// whether tablets is balanced, which decided by creating table process.
// Bring up another tserver, the table is not balanced and leaders is also
// not balanced. We verify that moves are scheduled,
// since the cluster is no longer balanced.
TEST_F(LeaderRebalancerTest, AddTserver) {
  const int kNumTServers = 3;
  // Under sanitizer builds each raft group churns leadership via natural
  // elections, and with many groups that churn perpetually creates a small
  // leader imbalance that keeps the cluster from ever reaching an exactly
  // balanced snapshot. Use a modest, divisible-by-4 count there for a clean
  // balance target. In non-sanitizer builds, keep the original 59 to exercise a
  // 'non-clean' balance target where floor(avg)/ceil(avg) differ.
#if defined(THREAD_SANITIZER) || defined(ADDRESS_SANITIZER)
  const int kNumTablets = 24;
#else
  const int kNumTablets = 59;
#endif

  cluster_opts_.num_tablet_servers = kNumTServers;
  FLAGS_leader_rebalancing_max_moves_per_round = 5;
  ASSERT_OK(CreateAndStartCluster());

  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Add a tablet server and verify that the master schedules some moves, and
  // the tablet servers copy bytes as appropriate.
  ASSERT_OK(cluster_->AddTabletServer());
  int tserver_size = cluster_->num_tablet_servers();
  LOG(INFO) << "add a tserver: " << cluster_->mini_tablet_server(tserver_size - 1)->uuid();

  // Leader master
  master::Master* master = cluster_->mini_master()->master();

  master::AutoRebalancerTask* replica_rebalancer = master->catalog_manager()->auto_rebalancer();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();
  ASSERT_NE(replica_rebalancer, nullptr);
  ASSERT_NE(leader_rebalancer, nullptr);

  // To wait replica_rebalancer execute some runs and reach balanced. Until the
  // replicas settle onto the new tserver it can't host its share of leaders, so
  // leader balance would be unreachable.
  SleepFor(MonoDelta::FromSeconds(20 * FLAGS_auto_rebalancing_interval_seconds));
  RunUntilLeaderBalanced();
}

TEST_F(LeaderRebalancerTest, RestartTserver) {
  const int kNumTServers = 4;
  // Under sanitizer builds keep the tablet count modest so natural-election
  // churn doesn't perpetually prevent an exactly balanced leader snapshot;
  // divisible by the tserver count for a clean balance target. In non-sanitizer
  // builds keep the original 59 to exercise a 'non-clean' balance target where
  // floor(avg)/ceil(avg) differ.
#if defined(THREAD_SANITIZER) || defined(ADDRESS_SANITIZER)
  const int kNumTablets = 24;
#else
  const int kNumTablets = 59;
#endif
  cluster_opts_.num_tablet_servers = kNumTServers;
  FLAGS_leader_rebalancing_max_moves_per_round = 5;
  ASSERT_OK(CreateAndStartCluster());

  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Leader master
  master::Master* master = cluster_->mini_master()->master();

  master::AutoRebalancerTask* replica_rebalancer = master->catalog_manager()->auto_rebalancer();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();
  ASSERT_NE(replica_rebalancer, nullptr);
  ASSERT_NE(leader_rebalancer, nullptr);

  ASSERT_OK(cluster_->mini_tablet_server(0)->Restart());
  // To wait replica_rebalancer execute some runs and reach balanced.
  SleepFor(MonoDelta::FromSeconds(10 * FLAGS_auto_rebalancing_interval_seconds));
  RunUntilLeaderBalanced();
}

TEST_F(LeaderRebalancerTest, TestMaintenanceMode) {
  SKIP_IF_SLOW_NOT_ALLOWED();
  constexpr const int kNumTServers = 3;
  constexpr const int kNumTablets = 10;
  cluster_opts_.num_tablet_servers = kNumTServers;
  FLAGS_leader_rebalancing_max_moves_per_round = 5;
  // No tserver is shut down here, so keep leadership stable (see the note on the
  // other placement-sensitive tests). We arrange the imbalance ourselves and
  // then check that the rebalancer never moves a leader onto the maintenance
  // mode tserver; a spurious election under TSAN could otherwise put one there
  // on its own and make the check racy. Only relax the failure timeout under
  // TSAN; other builds should exercise the default (~1.5s) failover behavior.
#ifdef THREAD_SANITIZER
  FLAGS_leader_failure_max_missed_heartbeat_periods = 15.0;
#endif
  ASSERT_OK(CreateAndStartCluster());

  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Leader master
  master::Master* master = cluster_->mini_master()->master();

  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();
  ASSERT_NE(leader_rebalancer, nullptr);

  constexpr const int kMmTserverIndex = 0;
  const string mm_uuid = cluster_->mini_tablet_server(kMmTserverIndex)->uuid();
  // Put the tserver into maintenance mode.
  ASSERT_OK(
      master->ts_manager()->SetTServerState(mm_uuid,
                                            TServerStatePB::MAINTENANCE_MODE,
                                            ChangeTServerStateRequestPB::ALLOW_MISSING_TSERVER,
                                            master->catalog_manager()->sys_catalog()));
  ASSERT_EQ(TServerStatePB::MAINTENANCE_MODE,
            master->ts_manager()->GetTServerState(mm_uuid));

  // Move all leaders onto the other two tservers, leaving the maintenance mode
  // tserver with none. A rebalancer that ignored maintenance mode would then
  // want to move some leaders back onto it to even things out.
  ASSERT_OK(MakeLeaderDistribution(
      {0, kNumTablets / 2, kNumTablets - kNumTablets / 2}, table_name()));
  std::map<string, int32_t> leader_map;
  AssertEventually([&] {
    ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
    ASSERT_EQ(0, leader_map[mm_uuid]);
  }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
  NO_PENDING_FATALS();

  // Run several rounds of leader rebalancing. Because the maintenance mode
  // tserver is excluded as a transfer destination, the rebalancer can never
  // even out the leaders: it must not move any onto the maintenance mode tserver.
  constexpr const int32_t kRounds = std::max(kNumTablets / 2, 3);
  for (int i = 0; i < kRounds; i++) {
    ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
    SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
  }

  // The maintenance mode tserver still holds no leaders (the rebalancer left it
  // alone), and the cluster cannot reach a balanced distribution while it is
  // excluded as a destination.
  ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
  ASSERT_EQ(0, leader_map[mm_uuid]);
  const Status status = CheckLeaderBalance();
  ASSERT_TRUE(status.IsIllegalState()) << status.ToString();
}

// Check that the global tie breaker in RunLeaderRebalanceForTable prefers a
// tserver with fewer leaders overall when two candidates are equally good for
// the table being balanced.
//
// Setup: two tables, each with 2 tablets and RF=3 on a 3 tserver cluster, so
// every tserver holds a replica of every tablet.
//   - table2 puts both of its leaders on ts0 ({2,0,0}). ts0 is over the target
//     for this table (ceil(2/3)=1) and has to give up one leader. The two
//     places it could go, ts1 and ts2, each hold 0 of their 2 replicas as
//     leaders, so they are equally good for table2.
//   - table1 is already balanced, but we put its second leader on whichever of
//     those two has the smaller uuid, so that tserver ends up with more leaders
//     overall.
//
// We rebalance table1 first to fill in the global counts, then rebalance
// table2. Since the two destinations are tied for table2, the choice comes down
// to the overall counts: the tserver with the larger uuid (0 leaders so far)
// should win over the one with the smaller uuid (1 leader).
//
// This is deterministic either way. With the tie breaker the leader lands on
// the larger uuid tserver. Without it the tie falls through to the uuid
// comparison, which always picks the smaller uuid tserver (the loaded one), and
// the check below fails. So the test actually guards against the tie breaker
// being removed, rather than passing or failing depending on the order the
// replicas happen to come back in.
TEST_F(LeaderRebalancerTest, MultiTableLeaderBalance) {
  const int kNumTServers = 3;
  const int kNumTablets = 2;

  // This test arranges and then verifies exact leader placements. Under TSAN,
  // CPU starvation can exceed the default ~1.5s leader failure timeout and cause
  // spurious elections that move leaders out from under the test, so make leader
  // failure detection far more tolerant to keep leadership stable. This test
  // does not shut any tserver down, so slower failover is harmless. Only relax
  // the timeout under TSAN; other builds should exercise the default failover
  // behavior, where a few re-elections during rebalancing are expected.
#ifdef THREAD_SANITIZER
  FLAGS_leader_failure_max_missed_heartbeat_periods = 15.0;
#endif

  cluster_opts_.num_tablet_servers = kNumTServers;
  ASSERT_OK(CreateAndStartCluster());

  const string kTable1Name = "multi_table_leader_balance_table1";
  workload_.reset(new TestWorkload(cluster_.get()));
  workload_->set_table_name(kTable1Name);
  workload_->set_num_tablets(kNumTablets);
  workload_->set_num_replicas(3);
  workload_->Setup();

  const string kTable2Name = "multi_table_leader_balance_table2";
  workload_.reset(new TestWorkload(cluster_.get()));
  workload_->set_table_name(kTable2Name);
  workload_->set_num_tablets(kNumTablets);
  workload_->set_num_replicas(3);
  workload_->Setup();

  // ts0 holds both of table2's leaders and is the source of the move. ts1 and
  // ts2 are the two tied destinations. We want the one with the smaller global
  // count to be the tserver with the larger uuid.
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  const string ts1_uuid = cluster_->mini_tablet_server(1)->uuid();
  const string ts2_uuid = cluster_->mini_tablet_server(2)->uuid();
  const string& lo_uuid = std::min(ts1_uuid, ts2_uuid);
  const string& hi_uuid = std::max(ts1_uuid, ts2_uuid);

  // table1 is balanced ({1,1,0} in some order), but we put its second leader on
  // the smaller uuid tserver, so once table1 is counted the global totals are
  // lo_uuid=1 and hi_uuid=0.
  std::vector<int32_t> table1_dist(kNumTServers, 0);
  table1_dist[0] = 1;
  if (lo_uuid == ts1_uuid) {
    table1_dist[1] = 1;
  } else {
    table1_dist[2] = 1;
  }
  ASSERT_OK(MakeLeaderDistribution(table1_dist, kTable1Name));
  // table2 keeps all its leaders on ts0, which forces exactly one move.
  ASSERT_OK(MakeLeaderDistribution({kNumTablets, 0, 0}, kTable2Name));

  using LeaderMap = std::map<string, int32_t>;

  // Wait for the leadership moves from MakeLeaderDistribution to settle. Under
  // TSAN natural elections keep nudging leadership, so give this a generous,
  // TSAN aware budget rather than the 30s default.
  AssertEventually([&] {
    LeaderMap dist1;
    LeaderMap dist2;
    ASSERT_OK(GetLeaderDistribution(&dist1, kTable1Name));
    ASSERT_OK(GetLeaderDistribution(&dist2, kTable2Name));
    ASSERT_EQ(1, dist1.at(ts0_uuid));
    ASSERT_EQ(1, dist1.at(lo_uuid));
    ASSERT_EQ(0, dist1.at(hi_uuid));
    ASSERT_EQ(kNumTablets, dist2.at(ts0_uuid));
  }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
  NO_PENDING_FATALS();

  master::Master* master = cluster_->mini_master()->master();

  TSDescriptorVector descriptors;
  master->ts_manager()->GetAllDescriptors(&descriptors);
  vector<string> tserver_uuids;
  for (const auto& e : descriptors) {
    if (!e->PresumedDead()) {
      tserver_uuids.emplace_back(e->permanent_uuid());
    }
  }

  // Start the global map at 0 for every tserver, just like RunLeaderRebalancer.
  std::unordered_map<string, int> global_leader_count;
  for (const auto& uuid : tserver_uuids) {
    global_leader_count[uuid] = 0;
  }

  scoped_refptr<TableInfo> table1_info;
  scoped_refptr<TableInfo> table2_info;
  {
    CatalogManager::ScopedLeaderSharedLock leaderlock(master->catalog_manager());
    master->catalog_manager()->GetTableInfoByName(kTable1Name, &table1_info);
    master->catalog_manager()->GetTableInfoByName(kTable2Name, &table2_info);
  }

  // Rebalance table1 first. Nothing moves (it is already balanced), but its
  // leader counts get added to the global map (ts0+1, lo_uuid+1, hi_uuid+0),
  // which sets up the imbalance the tie breaker needs.
  ASSERT_OK(RunLeaderRebalanceForTable(table1_info, tserver_uuids, &global_leader_count));
  ASSERT_EQ(1, global_leader_count.at(lo_uuid));
  ASSERT_EQ(0, global_leader_count.at(hi_uuid));

  // Now rebalance table2. ts0 has 2 leaders but the target is ceil(2/3)=1, so it
  // sheds one. lo_uuid and hi_uuid are tied for table2 (0 of 2 each), but their
  // global counts differ (1 vs 0), so the leader should go to hi_uuid.
  ASSERT_OK(RunLeaderRebalanceForTable(table2_info, tserver_uuids, &global_leader_count));

  // Wait for table2's move to settle, then check that hi_uuid (not lo_uuid) got
  // the leader. Without the tie breaker the tie falls back to the smaller uuid
  // (lo_uuid, the one we loaded earlier), leaving the cluster skewed overall.
  AssertEventually([&] {
    LeaderMap dist2;
    ASSERT_OK(GetLeaderDistribution(&dist2, kTable2Name));
    ASSERT_EQ(1, dist2.at(ts0_uuid));
    ASSERT_EQ(1, dist2.at(hi_uuid));
    ASSERT_EQ(0, dist2.at(lo_uuid));
  }, MonoDelta::FromSeconds(120));
  NO_PENDING_FATALS();
}

// Check that the post-loop global pass corrects cross-table skew that per-table
// balancing leaves behind.
//
// Setup: three single-tablet RF=3 tables on a 3 tserver cluster, with every
// leader forced onto ts0 ({3,0,0} globally). The per-table loop schedules
// nothing (each single-tablet table is already balanced), yet the cluster is
// badly skewed. The global pass should notice ts0 is above the global ceiling
// (ceil(3/3)=1) and spread the leaders to one per tserver. Without the global
// pass the per-table loop alone leaves ts0 holding all three, so this guards
// the global pass from regressing.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceAcrossTables) {
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());
  // 3 tables / 3 tservers divides evenly, so the ideal spread is {1,1,1}.
  NO_FATALS(CheckGlobalLeaderBalanceConverges(3, "global_leader_balance_table"));
}

// Like GlobalLeaderBalanceAcrossTables, but with a leader count that does not
// divide evenly across the tservers, which is the case the global pass used to
// get stuck on.
//
// Setup: five single-tablet RF=3 tables on a 3 tserver cluster, every leader
// forced onto ts0 ({5,0,0} globally). The ideal spread is {2,2,1} (floor(5/3)=1,
// ceil(5/3)=2).
//
// The point of this test is the ceiling-vs-floor destination bar. When the
// global pass only sends leaders to tservers strictly below the floor, ts0 can
// fill ts1 and ts2 up to one leader each and then stall at {3,1,1}, leaving ts0
// permanently above the ceiling. Allowing a destination anywhere below the
// ceiling lets ts0 hand a second leader to one of them, reaching {2,2,1}. So
// this test fails if the destination bar regresses back to the floor.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceUneven) {
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());
  NO_FATALS(CheckGlobalLeaderBalanceConverges(5, "global_leader_uneven_table"));
}

// The global pass must never send a leader to a tserver in maintenance mode,
// and must leave such a tserver out of the average it balances toward.
//
// Setup: four single-tablet RF=3 tables with every leader on ts0, then ts2 is
// put into maintenance mode. Only the global pass can rebalance these tables (a
// single-tablet table is balanced on its own), and with ts2 excluded it should
// even the leaders across ts0 and ts1 only, ending at {2,2,0} and never placing
// a leader on the draining ts2.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceSkipsMaintenanceMode) {
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  constexpr const int kNumTables = 4;
  vector<string> table_names;
  NO_FATALS(CreateSingleTabletTablesOnTs0(
      kNumTables, "global_leader_maint_table", &table_names));

  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  const string ts1_uuid = cluster_->mini_tablet_server(1)->uuid();
  const string ts2_uuid = cluster_->mini_tablet_server(2)->uuid();
  using LeaderMap = std::map<string, int32_t>;

  // Wait for all leaders to land on ts0.
  ASSERT_EVENTUALLY([&] {
    LeaderMap totals;
    ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
    ASSERT_EQ(kNumTables, totals.at(ts0_uuid));
  });

  master::Master* master = cluster_->mini_master()->master();
  // Put ts2 into maintenance mode so the global pass must avoid it both as a
  // destination and in the average it balances toward.
  ASSERT_OK(master->ts_manager()->SetTServerState(
      ts2_uuid,
      TServerStatePB::MAINTENANCE_MODE,
      ChangeTServerStateRequestPB::ALLOW_MISSING_TSERVER,
      master->catalog_manager()->sys_catalog()));

  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();

  constexpr const int32_t kRetries = 10;
  LeaderMap totals;
  for (int i = 0; i < kRetries; i++) {
    SCOPED_TRACE(strings::Substitute("try $0", i));
    ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
    SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
    ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
    if (totals[ts2_uuid] == 0 &&
        totals[ts0_uuid] == kNumTables / 2 &&
        totals[ts1_uuid] == kNumTables / 2) {
      break;
    }
  }

  ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
  // ts2 must hold no leaders, and the rest are split evenly over ts0 and ts1.
  ASSERT_EQ(0, totals[ts2_uuid]);
  ASSERT_EQ(kNumTables / 2, totals[ts0_uuid]);
  ASSERT_EQ(kNumTables / 2, totals[ts1_uuid]);
}

// The global pass must honor leader_rebalancing_max_moves_per_round. With the
// cap set to 1 and five single-tablet tables all led by ts0 (so per-table
// balancing is a no-op and only the global pass schedules anything), a single
// round should schedule exactly one move even though more are needed to balance.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceRespectsMaxMovesPerRound) {
  const auto saved_max_moves = FLAGS_leader_rebalancing_max_moves_per_round;
  FLAGS_leader_rebalancing_max_moves_per_round = 1;

  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  constexpr const int kNumTables = 5;
  vector<string> table_names;
  NO_FATALS(CreateSingleTabletTablesOnTs0(
      kNumTables, "global_leader_cap_table", &table_names));

  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  using LeaderMap = std::map<string, int32_t>;
  ASSERT_EVENTUALLY([&] {
    LeaderMap totals;
    ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
    ASSERT_EQ(kNumTables, totals.at(ts0_uuid));
  });

  master::Master* master = cluster_->mini_master()->master();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();

  // A single round: the scheduled-move count reflects only the global pass
  // (per-table balancing does nothing for single-tablet tables), and the cap
  // must hold it to one even though four moves are needed to reach {2,2,1}.
  ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
  const int scheduled = MovesScheduledLastRound();

  // Restore the flag before asserting so a failure here doesn't leak it into
  // later tests.
  FLAGS_leader_rebalancing_max_moves_per_round = saved_max_moves;
  ASSERT_EQ(1, scheduled);
}

// Regression test: --leader_rebalancing_max_moves_per_round used to apply per
// table, so a round over N skewed tables could schedule up to N * cap transfers.
// The cap is now shared by all tables in a round.
TEST_F(LeaderRebalancerTest, LeaderRebalancingMaxMovesPerRoundIsPerRoundNotPerTable) {
  constexpr int kNumTServers = 3;
  constexpr int kNumTables = 4;

  // Fail the step-downs so leadership stays as arranged below. A move is
  // counted as scheduled before its RPC, so failed moves still count.
  FLAGS_auto_leader_rebalancing_fail_moves_for_test = true;

  cluster_opts_.num_tablet_servers = kNumTServers;
  ASSERT_OK(CreateAndStartCluster());
  // CreateAndStartCluster() turns the replica rebalancer on; switch it off.
  FLAGS_auto_rebalancing_enabled = false;

  // Two tablets per table, all led by ts0, leave ts0 above each table's
  // ceiling of one leader, so every table wants one transfer.
  vector<string> table_names;
  NO_FATALS(CreateSkewedTables(kNumTables, "per_round_cap_table_", {2, 0, 0}, &table_names));

  // A cap of 1 runs out on the first table, so also try 3, which has to be
  // carried across tables. Step-downs fail, so every round starts the same.
  for (const int cap : {1, 3}) {
    FLAGS_leader_rebalancing_max_moves_per_round = cap;
    int64_t scheduled = 0;
    NO_FATALS(RunRoundAndCountScheduledMoves(&scheduled));
    ASSERT_EQ(cap, scheduled)
        << "one round scheduled " << scheduled << " transfers across "
        << kNumTables << " skewed tables with the per-round cap at " << cap;
  }
}

// A table seeded {3,3,0} has two source tservers that each want to shed a
// leader. With a cap of 1 the planner must stop after the first one.
TEST_F(LeaderRebalancerTest, LeaderRebalancingMaxMovesPerRoundStopsAtCapAcrossSources) {
  FLAGS_auto_leader_rebalancing_fail_moves_for_test = true;
  FLAGS_leader_rebalancing_max_moves_per_round = 1;

  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());
  FLAGS_auto_rebalancing_enabled = false;

  vector<string> table_names;
  NO_FATALS(CreateSkewedTables(1, "cap_across_sources_table_", {3, 3, 0}, &table_names));

  int64_t scheduled = 0;
  NO_FATALS(RunRoundAndCountScheduledMoves(&scheduled));
  ASSERT_EQ(1, scheduled);
}

// The global pass is deferred to a later round whenever per-table balancing
// still has moves to make, so the two never act on the cluster at the same
// time (which would race on the same tablets).
//
// Setup: one 9-tablet table seeded badly skewed ({7,2,0}), which keeps the
// per-table loop busy, plus two single-tablet tables holding a purely global
// skew (all leaders on ts0, movable only by the global pass). In the round
// where the per-table loop works the skewed table, the single-tablet leaders
// must stay put because the global pass does not run.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceDeferredWhilePerTableBusy) {
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  // A 9-tablet table seeded {7,2,0}: per-table balancing has work to do here.
  const string kSkewedTable = "global_leader_gate_skewed";
  workload_.reset(new TestWorkload(cluster_.get()));
  workload_->set_table_name(kSkewedTable);
  workload_->set_num_tablets(9);
  workload_->set_num_replicas(3);
  workload_->Setup();
  ASSERT_OK(MakeLeaderDistribution({7, 2, 0}, kSkewedTable));

  // Single-tablet tables whose leaders are all on ts0: only the global pass can
  // move these.
  constexpr const int kNumGlobalTables = 2;
  vector<string> global_tables;
  NO_FATALS(CreateSingleTabletTablesOnTs0(
      kNumGlobalTables, "global_leader_gate_table", &global_tables));

  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  using LeaderMap = std::map<string, int32_t>;

  // Wait for the seeded distributions to settle.
  ASSERT_EVENTUALLY([&] {
    LeaderMap skewed;
    ASSERT_OK(GetLeaderDistribution(&skewed, kSkewedTable));
    ASSERT_EQ(7, skewed.at(ts0_uuid));
    LeaderMap global_totals;
    ASSERT_OK(GlobalLeaderDistribution(global_tables, &global_totals));
    ASSERT_EQ(kNumGlobalTables, global_totals.at(ts0_uuid));
  });

  master::Master* master = cluster_->mini_master()->master();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();

  // One round. The per-table loop has work (the skewed table), so the global
  // pass is gated off this round.
  ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
  // Give any erroneously-issued global transfers time to land before asserting
  // that they did not happen.
  SleepFor(MonoDelta::FromMilliseconds(5 * FLAGS_heartbeat_interval_ms));

  // The global-skew tables must be untouched: their leaders are still all on
  // ts0 because the global pass did not run this round.
  LeaderMap global_totals;
  ASSERT_OK(GlobalLeaderDistribution(global_tables, &global_totals));
  ASSERT_EQ(kNumGlobalTables, global_totals[ts0_uuid]);

  // Sanity check that the per-table loop actually had work this round (so the
  // gate was exercised): the skewed table moves off {7,2,0}.
  ASSERT_EVENTUALLY([&] {
    LeaderMap skewed;
    ASSERT_OK(GetLeaderDistribution(&skewed, kSkewedTable));
    ASSERT_LT(skewed[ts0_uuid], 7);
  });
}

// Single-replica (RF=1) tables have no follower to hand leadership to. Their
// leaders are counted as load (so the pass won't pile movable leaders onto a
// tserver already busy with them) but must never be moved. This exercises that
// edge case: a mix of RF=1 and RF=3 tables where the RF=1 leaders stay put and
// the pass keeps working normally.
TEST_F(LeaderRebalancerTest, GlobalLeaderBalanceIgnoresSingleReplicaTables) {
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());
  // Disable replica rebalancing so RF=1 replicas (which are also their leaders)
  // aren't relocated out from under us; we only want to observe leader moves.
  const bool saved_auto_rebalancing = FLAGS_auto_rebalancing_enabled;
  FLAGS_auto_rebalancing_enabled = false;

  // A few RF=1 tables: the sole replica is the leader and cannot be moved.
  constexpr const int kNumRf1Tables = 4;
  vector<string> rf1_tables;
  for (int i = 0; i < kNumRf1Tables; i++) {
    const string name = strings::Substitute("global_leader_rf1_table$0", i);
    rf1_tables.emplace_back(name);
    workload_.reset(new TestWorkload(cluster_.get()));
    workload_->set_table_name(name);
    workload_->set_num_tablets(1);
    workload_->set_num_replicas(1);
    workload_->Setup();
  }

  // RF=3 tables with every leader piled on ts0: a global skew the pass can fix
  // while the RF=1 tables are present.
  vector<string> rf3_tables;
  NO_FATALS(CreateSingleTabletTablesOnTs0(3, "global_leader_rf1_mixed_table", &rf3_tables));

  using LeaderMap = std::map<string, int32_t>;
  // Snapshot where each RF=1 leader lives; it must not change.
  LeaderMap rf1_before;
  ASSERT_OK(GlobalLeaderDistribution(rf1_tables, &rf1_before));

  master::Master* master = cluster_->mini_master()->master();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();

  // Run several rounds; the RF=1 tables must not trip up the pass.
  for (int i = 0; i < 10; i++) {
    ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
    SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
  }

  LeaderMap rf1_after;
  ASSERT_OK(GlobalLeaderDistribution(rf1_tables, &rf1_after));

  // Restore before asserting so a failure doesn't leak the flag into later tests.
  FLAGS_auto_rebalancing_enabled = saved_auto_rebalancing;

  // RF=1 leaders are immovable, so their placement is unchanged.
  ASSERT_EQ(rf1_before, rf1_after);
}

class FilterSoftDeletedTableTest :
    public LeaderRebalancerTest,
    public ::testing::WithParamInterface<bool> {
};

INSTANTIATE_TEST_SUITE_P(, FilterSoftDeletedTableTest, ::testing::Bool());
TEST_P(FilterSoftDeletedTableTest, TestFilterSofteDeletedTable) {
  FLAGS_leader_rebalancing_ignore_soft_deleted_tables = GetParam();

  constexpr const int kNumTServers = 3;
  constexpr const int kNumTablets = 9;
  constexpr const int kNumReplicas = 3;
  constexpr const char* const soft_deleted_table = "soft_deleted_table";

  // Keep leadership stable so the soft deleted table's distribution reflects the
  // rebalancer's decisions rather than TSAN induced spurious elections: with the
  // default ~1.5s failure timeout, random elections drift a small table toward a
  // balanced distribution, which would defeat the "not rebalanced" check. This
  // test does not shut any tserver down, so slower failover is harmless. Only
  // relax the timeout under TSAN; other builds should exercise the default
  // failover behavior.
#ifdef THREAD_SANITIZER
  FLAGS_leader_failure_max_missed_heartbeat_periods = 15.0;
#endif

  cluster_opts_.num_tablet_servers = kNumTServers;
  ASSERT_OK(CreateAndStartCluster());

  CreateWorkloadTable(kNumTablets, /*num_replicas*/ kNumReplicas);

  // Simulate the leader distribution.
  std::vector<int32_t> leader_distribution = {4, 4, 1};
  ASSERT_OK(MakeLeaderDistribution(leader_distribution, table_name()));
  SleepFor(MonoDelta::FromMilliseconds(3000));

  string first_table = table_name();

  // Create a new table.
  workload_.reset(new TestWorkload(cluster_.get()));
  workload_->set_table_name(soft_deleted_table);
  workload_->set_num_tablets(kNumTablets);
  workload_->set_num_replicas(kNumReplicas);
  workload_->Setup();

  // Simulate the leader distribution.
  ASSERT_OK(MakeLeaderDistribution(leader_distribution, soft_deleted_table));
  SleepFor(MonoDelta::FromMilliseconds(3000));

  // Delete the table 'soft_deleted_table'.
  ASSERT_OK(workload_->client()->SoftDeleteTable(soft_deleted_table, 3600));

  master::Master* master = cluster_->mini_master()->master();
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      master->catalog_manager()->auto_leader_rebalancer();

  // The first (non-deleted) table always gets balanced: 3 leaders per tserver.
  // Retry over a TSAN aware budget since the cluster churns under load.
  AssertEventually([&] {
    ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
    SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
    std::map<string, int32_t> leader_map;
    ASSERT_OK(GetLeaderDistribution(&leader_map, first_table));
    for (const auto& leader : leader_map) {
      ASSERT_EQ(3, leader.second);
    }
  }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
  NO_PENDING_FATALS();

  std::map<string, int32_t> leader_map;
  ASSERT_OK(GetLeaderDistribution(&leader_map, soft_deleted_table));
  if (FLAGS_leader_rebalancing_ignore_soft_deleted_tables) {
    // The soft deleted table is skipped by the rebalancer, so it must not reach
    // the balanced distribution (3 leaders on every tserver). Individual leader
    // counts can still drift via natural elections, so only assert it is not
    // fully balanced rather than that every count differs from 3.
    bool fully_balanced = true;
    for (const auto& leader : leader_map) {
      if (leader.second != 3) {
        fully_balanced = false;
        break;
      }
    }
    ASSERT_FALSE(fully_balanced);
  } else {
    // The soft deleted table is rebalanced along with the rest.
    AssertEventually([&] {
      ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
      SleepFor(MonoDelta::FromMilliseconds(FLAGS_heartbeat_interval_ms));
      std::map<string, int32_t> m;
      ASSERT_OK(GetLeaderDistribution(&m, soft_deleted_table));
      for (const auto& leader : m) {
        ASSERT_EQ(3, leader.second);
      }
    }, MonoDelta::FromSeconds(kLeaderBalanceTimeoutSeconds));
    NO_PENDING_FATALS();
  }
}

// Covers all six counters wired in auto_leader_rebalancer.cc:
//   * rounds_completed advances each time RunLeaderRebalancer runs on the leader
//   * moves_scheduled advances on a round that plans transfers
//   * moves_completed advances once moves are allowed to succeed (round 2+)
//   * moves_failed advances when RPCs are forced to fail
//   * global_pass_skipped advances on a round where per-table balancing was busy
//   * task_errors stays flat while RunLeaderRebalancer() returns OK
TEST_F(LeaderRebalancerTest, RebalancerMetrics) {
  const int kNumTServers = 3;
  const int kNumTablets = 6;
  cluster_opts_.num_tablet_servers = kNumTServers;
  ASSERT_OK(CreateAndStartCluster());
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Pile every leader onto ts0 so the rebalancer has transfers to schedule and
  // per-table balancing has work this round.
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  ASSERT_OK(MakeLeaderDistribution({kNumTablets, 0, 0}, table_name()));
  using LeaderMap = std::map<string, int32_t>;
  ASSERT_EVENTUALLY([&] {
    LeaderMap leader_map;
    ASSERT_OK(GetLeaderDistribution(&leader_map, table_name()));
    ASSERT_GT(leader_map[ts0_uuid], kNumTablets / kNumTServers);
  });

  master::AutoLeaderRebalancerTask* leader_rebalancer =
      cluster_->mini_master()->master()->catalog_manager()->auto_leader_rebalancer();

  // Round 1: force every step-down to fail. Moves are planned (so
  // per-table balancing is busy), each RPC fails, and the global pass is
  // skipped because per-table still had work to schedule.
  const int64_t rounds_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_rounds_completed);
  const int64_t scheduled_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_scheduled);
  const int64_t completed_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_completed);
  const int64_t failed_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_failed);
  const int64_t skipped_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_global_pass_skipped);
  const int64_t task_errors_before = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_task_errors);

  FLAGS_auto_leader_rebalancing_fail_moves_for_test = true;
  ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());

  const int64_t rounds_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_rounds_completed);
  const int64_t scheduled_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_scheduled);
  const int64_t completed_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_completed);
  const int64_t failed_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_moves_failed);
  const int64_t skipped_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_global_pass_skipped);
  const int64_t task_errors_after_r1 = GetLeaderMasterCounterValue(
      &METRIC_auto_leader_rebalancer_task_errors);

  ASSERT_EQ(rounds_before + 1, rounds_after_r1);
  ASSERT_GT(failed_after_r1, failed_before);
  // No successful moves this round: every RPC was forced to fail.
  ASSERT_EQ(completed_before, completed_after_r1);
  // But the transfers we tried to issue are counted as 'scheduled'.
  ASSERT_GT(scheduled_after_r1, scheduled_before);
  // The invariant 'scheduled = completed + failed' holds over this round's
  // deltas.
  ASSERT_EQ(scheduled_after_r1 - scheduled_before,
            (completed_after_r1 - completed_before) +
                (failed_after_r1 - failed_before));
  // Per-table balancing scheduled moves, so the global pass was gated off.
  ASSERT_EQ(skipped_before + 1, skipped_after_r1);
  // RunLeaderRebalancer() returned OK, so the warning-severity counter for
  // unexpected failures must not advance.
  ASSERT_EQ(task_errors_before, task_errors_after_r1);

  // Round 2+: allow moves to succeed. Rerun until moves_completed advances,
  // proving successful transfers are counted.
  FLAGS_auto_leader_rebalancing_fail_moves_for_test = false;
  ASSERT_EVENTUALLY([&] {
    ASSERT_OK(leader_rebalancer->RunLeaderRebalancer());
    ASSERT_GT(GetLeaderMasterCounterValue(
        &METRIC_auto_leader_rebalancer_moves_completed), completed_before);
  });
}

// The loop must run its first pass as soon as this master is leader-ready, not
// an interval later: at the production default below, a master that sleeps the
// interval first is idle for an hour after startup or failover.
TEST_F(LeaderRebalancerTest, FirstPassDoesNotWaitOutFullInterval) {
  const int kNumTServers = 3;
  const int kNumTablets = 6;
  cluster_opts_.num_tablet_servers = kNumTServers;
  FLAGS_auto_leader_rebalancing_interval_seconds = 3600;
  ASSERT_OK(CreateAndStartCluster(/*enable_leader_rebalancing=*/true));
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  ASSERT_EVENTUALLY([&] {
    ASSERT_LT(0, NumLoopIterations());
  });
}

// An interval of 0 is reachable -- the flag has no validator and is runtime
// settable -- and reads as "rebalance as often as possible". The loop must
// still pace itself rather than spin on RunLeaderRebalancer().
TEST_F(LeaderRebalancerTest, ZeroIntervalDoesNotSpin) {
  const int kNumTServers = 3;
  const int kNumTablets = 6;
  cluster_opts_.num_tablet_servers = kNumTServers;
  FLAGS_auto_leader_rebalancing_interval_seconds = 0;
  ASSERT_OK(CreateAndStartCluster(/*enable_leader_rebalancing=*/true));
  CreateWorkloadTable(kNumTablets, /*num_replicas*/ 3);

  // Let the loop get going before counting, so that the window below measures
  // its steady-state pace and not the wait for leadership.
  ASSERT_EVENTUALLY([&] {
    ASSERT_LT(0, NumLoopIterations());
  });

  static constexpr int kWindowSecs = 3;
  const int before = NumLoopIterations();
  SleepFor(MonoDelta::FromSeconds(kWindowSecs));
  // The one-second floor on the interval caps the window at kWindowSecs passes
  // or so; a loop that doesn't clamp turns over thousands of times in the same
  // window, so the bound need not be tight to catch a spin.
  ASSERT_GT(10, NumLoopIterations() - before);
}

// A tablet that isn't running yet, e.g. one of a table that's still being
// created, has no locations to report. Both passes should skip it instead of
// giving up on every other table for the round.
TEST_F(LeaderRebalancerTest, NonRunningTabletDoesNotAbortRound) {
  constexpr int kNumTables = 3;
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  // Single-tablet tables with every leader on ts0: each table is balanced on
  // its own, so the per-table pass has nothing to do and the global pass runs
  // in the same round, with ts0 overloaded. That way the round goes through
  // the tablet loops of both passes. The global pass returns early when the
  // cluster is balanced, so a balanced setup wouldn't reach its loop.
  vector<string> table_names;
  NO_FATALS(CreateSingleTabletTablesOnTs0(kNumTables, "global_skew", &table_names));
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  using LeaderMap = std::map<string, int32_t>;
  ASSERT_EVENTUALLY([&] {
    LeaderMap totals;
    ASSERT_OK(GlobalLeaderDistribution(table_names, &totals));
    ASSERT_EQ(kNumTables, totals[ts0_uuid]);
  });

  // The catalog moves a tablet from CREATING to RUNNING once it's reported
  // with a leader. Holding up bootstrap keeps the new table's tablet short of
  // that for the length of the test.
  FLAGS_tablet_bootstrap_inject_latency_ms = 15000;
  const string kCreatingTable = "creating_table";
  NO_FATALS(StartCreatingTable(kCreatingTable, workload_->client().get()));
  scoped_refptr<TabletInfo> creating_tablet;
  NO_FATALS(GetOnlyTablet(kCreatingTable, &creating_tablet));
  ASSERT_FALSE(IsRunning(creating_tablet));

  // Both passes visit every table here: the global pass only stops early when
  // it runs out of moves, and it needs 2 of the 10 allowed per round.
  int64_t scheduled = 0;
  NO_FATALS(RunRoundAndCountScheduledMoves(&scheduled));
  ASSERT_LT(0, scheduled) << "the global pass didn't move any leaders";

  // Otherwise the round above didn't test anything.
  ASSERT_FALSE(IsRunning(creating_tablet));
}

// Skipped tablets have no leader, so they shouldn't count toward the
// per-tserver target. If they did, a table with a new range stuck in CREATING
// would look more balanced than it is.
TEST_F(LeaderRebalancerTest, NonRunningTabletsDontRaiseTarget) {
  constexpr int kNumRanges = 3;
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  const string kTableName = "new_ranges";
  client::KuduSchema schema;
  client::KuduSchemaBuilder b;
  b.AddColumn("key")->Type(client::KuduColumnSchema::INT32)->NotNull()->PrimaryKey();
  ASSERT_OK(b.Build(&schema));
  // Range 'i' covers [i * 10, (i + 1) * 10).
  const auto range_bound = [&](int i) {
    KuduPartialRow* row = schema.NewRow();
    CHECK_OK(row->SetInt32("key", i * 10));
    return row;
  };
  {
    shared_ptr<client::KuduClient> client;
    ASSERT_OK(cluster_->CreateClient(nullptr, &client));
    unique_ptr<client::KuduTableCreator> creator(client->NewTableCreator());
    creator->table_name(kTableName)
        .schema(&schema)
        .set_range_partition_columns({ "key" })
        .num_replicas(3);
    for (int i = 0; i < kNumRanges; ++i) {
      creator->add_range_partition(range_bound(i), range_bound(i + 1));
    }
    ASSERT_OK(creator->Create());
  }
  workload_.reset(new TestWorkload(cluster_.get()));
  workload_->set_table_name(kTableName);
  workload_->set_schema(schema);
  workload_->Setup();

  // With all 3 leaders on ts0, the target is 1 leader per tserver.
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  ASSERT_OK(MakeLeaderDistribution({ kNumRanges, 0, 0 }, kTableName));
  using LeaderMap = std::map<string, int32_t>;
  ASSERT_EVENTUALLY([&] {
    LeaderMap leader_map;
    ASSERT_OK(GetLeaderDistribution(&leader_map, kTableName));
    ASSERT_EQ(kNumRanges, leader_map[ts0_uuid]);
  });

  // Add one more range whose tablet stays in CREATING.
  FLAGS_tablet_bootstrap_inject_latency_ms = 15000;
  unique_ptr<client::KuduTableAlterer> alterer(
      workload_->client()->NewTableAlterer(kTableName));
  alterer->AddRangePartition(range_bound(kNumRanges), range_bound(kNumRanges + 1));
  ASSERT_OK(alterer->wait(false)->Alter());

  master::CatalogManager* catalog_manager =
      cluster_->mini_master()->master()->catalog_manager();
  scoped_refptr<TabletInfo> creating_tablet;
  ASSERT_EVENTUALLY([&] {
    scoped_refptr<TableInfo> table;
    {
      CatalogManager::ScopedLeaderSharedLock l(catalog_manager);
      ASSERT_OK(l.first_failed_status());
      catalog_manager->GetTableInfoByName(kTableName, &table);
    }
    ASSERT_NE(nullptr, table.get());
    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    ASSERT_EQ(kNumRanges + 1, tablets.size());
    creating_tablet.reset();
    for (const auto& t : tablets) {
      if (!IsRunning(t)) {
        ASSERT_EQ(nullptr, creating_tablet.get());
        creating_tablet = t;
      }
    }
    ASSERT_NE(nullptr, creating_tablet.get());
  });

  // Counting all 4 tablets would make the target 2 and move only 1 leader.
  int64_t scheduled = 0;
  NO_FATALS(RunRoundAndCountScheduledMoves(&scheduled));
  ASSERT_EQ(2, scheduled);

  // Otherwise the round above didn't test anything.
  ASSERT_FALSE(IsRunning(creating_tablet));
}

// The metric description and the docs say losing master leadership in the
// middle of a round isn't a task error, so RunLeaderRebalancer() should return
// OK for it wherever in the round it happens.
TEST_F(LeaderRebalancerTest, LosingLeadershipMidRoundIsNotAnError) {
  constexpr int kNumMasters = 3;
  constexpr int kNumTables = 3;
  constexpr int kNumTablets = 3;
  cluster_opts_.num_masters = kNumMasters;
  cluster_opts_.num_tablet_servers = 3;
  ASSERT_OK(CreateAndStartCluster());

  int leader_idx;
  ASSERT_OK(cluster_->GetLeaderMasterIndex(&leader_idx));
  master::Master* leader = cluster_->mini_master(leader_idx)->master();

  vector<string> tablet_ids;
  for (int i = 0; i < kNumTables; ++i) {
    workload_.reset(new TestWorkload(cluster_.get()));
    workload_->set_table_name(strings::Substitute("skewed$0", i));
    workload_->set_num_tablets(kNumTablets);
    workload_->set_num_replicas(3);
    workload_->Setup();
    scoped_refptr<TableInfo> table;
    {
      CatalogManager::ScopedLeaderSharedLock l(leader->catalog_manager());
      ASSERT_OK(l.first_failed_status());
      leader->catalog_manager()->GetTableInfoByName(workload_->table_name(), &table);
    }
    ASSERT_NE(nullptr, table.get());
    vector<scoped_refptr<TabletInfo>> tablets;
    table->GetAllTablets(&tablets);
    for (const auto& t : tablets) {
      tablet_ids.emplace_back(t->id());
    }
  }

  // Put every leader on ts0, so every table wants transfers.
  const string ts0_uuid = cluster_->mini_tablet_server(0)->uuid();
  ASSERT_EVENTUALLY([&] {
    for (const auto& tablet_id : tablet_ids) {
      client::KuduTablet* ptr;
      ASSERT_OK(workload_->client()->GetTablet(tablet_id, &ptr));
      unique_ptr<client::KuduTablet> tablet(ptr);
      string leader_uuid;
      for (const auto* replica : tablet->replicas()) {
        if (replica->is_leader()) {
          leader_uuid = replica->ts().uuid();
        }
      }
      ASSERT_FALSE(leader_uuid.empty());
      if (leader_uuid != ts0_uuid) {
        LeaderStepDownRequestPB req;
        req.set_dest_uuid(leader_uuid);
        req.set_tablet_id(tablet_id);
        req.set_new_leader_uuid(ts0_uuid);
        req.set_mode(consensus::GRACEFUL);
        LeaderStepDownResponsePB resp;
        RpcController rpc;
        ignore_result(cluster_->tserver_consensus_proxy(
            cluster_->tablet_server_index_by_uuid(leader_uuid))->LeaderStepDown(req, &resp, &rpc));
      }
      ASSERT_EQ(ts0_uuid, leader_uuid);
    }
  });

  // The round's first step-down opens the rebalancer's connection to ts0,
  // which the delay below makes slow. Leadership moves while it waits, and
  // the tables after the first one then gather their tablets as a follower.
  constexpr int kNegotiationDelayMs = 4000;
  FLAGS_rpc_negotiation_inject_delay_ms = kNegotiationDelayMs;
  master::AutoLeaderRebalancerTask* leader_rebalancer =
      leader->catalog_manager()->auto_leader_rebalancer();
  const auto counter_value = [&](CounterPrototype* prototype) {
    return prototype->Instantiate(leader->metric_entity())->value();
  };
  const int64_t rounds_before =
      counter_value(&METRIC_auto_leader_rebalancer_rounds_completed);
  const int64_t scheduled_before =
      counter_value(&METRIC_auto_leader_rebalancer_moves_scheduled);
  Status round_status;
  std::thread round([&] { round_status = leader_rebalancer->RunLeaderRebalancer(); });

  SleepFor(MonoDelta::FromSeconds(1));
  const string new_leader_uuid =
      cluster_->mini_master((leader_idx + 1) % kNumMasters)->permanent_uuid();
  consensus::LeaderStepDownResponsePB resp;
  const Status transfer_status = leader->catalog_manager()->sys_catalog()->tablet_replica()
      ->consensus()->TransferLeadership(new_leader_uuid, &resp);
  round.join();
  FLAGS_rpc_negotiation_inject_delay_ms = 0;
  ASSERT_OK(transfer_status);
  ASSERT_FALSE(resp.has_error()) << resp.ShortDebugString();
  ASSERT_EVENTUALLY([&] {
    int idx;
    ASSERT_OK(cluster_->GetLeaderMasterIndex(&idx));
    ASSERT_NE(leader_idx, idx);
  });

  ASSERT_OK(round_status);
  // A move was made and the round didn't finish, so leadership was lost
  // partway through rather than before the round started or after it ended.
  ASSERT_LT(scheduled_before,
            counter_value(&METRIC_auto_leader_rebalancer_moves_scheduled));
  ASSERT_EQ(rounds_before,
            counter_value(&METRIC_auto_leader_rebalancer_rounds_completed));
}

}  // namespace master
}  // namespace kudu
