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

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <gflags/gflags_declare.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "kudu/clock/logical_clock.h"
#include "kudu/common/common.pb.h"
#include "kudu/common/schema.h"
#include "kudu/common/timestamp.h"
#include "kudu/common/wire_protocol-test-util.h"
#include "kudu/common/wire_protocol.pb.h"
#include "kudu/consensus/consensus-test-util.h"
#include "kudu/consensus/consensus.pb.h"
#include "kudu/consensus/consensus_meta.h"
#include "kudu/consensus/consensus_meta_manager.h"
#include "kudu/consensus/consensus_peers.h"
#include "kudu/consensus/consensus_queue.h"
#include "kudu/consensus/log.h"
#include "kudu/consensus/log.pb.h"
#include "kudu/consensus/log_index.h"
#include "kudu/consensus/log_reader.h"
#include "kudu/consensus/log_util.h"
#include "kudu/consensus/metadata.pb.h"
#include "kudu/consensus/opid.pb.h"
#include "kudu/consensus/opid_util.h"
#include "kudu/consensus/quorum_util.h"
#include "kudu/consensus/raft_consensus.h"
#include "kudu/consensus/time_manager.h"
#include "kudu/fs/fs_manager.h"
#include "kudu/gutil/casts.h"
#include "kudu/gutil/macros.h"
#include "kudu/gutil/map-util.h"
#include "kudu/gutil/ref_counted.h"
#include "kudu/gutil/strings/strcat.h"
#include "kudu/gutil/strings/substitute.h"
#include "kudu/tablet/metadata.pb.h"
#include "kudu/util/async_util.h"
#include "kudu/util/condition_variable.h"
#include "kudu/util/countdown_latch.h"
#include "kudu/util/mem_tracker.h"
#include "kudu/util/metrics.h"
#include "kudu/util/monotime.h"
#include "kudu/util/mutex.h"
#include "kudu/util/pb_util.h"
#include "kudu/util/scoped_cleanup.h"
#include "kudu/util/status.h"
#include "kudu/util/status_callback.h"
#include "kudu/util/test_macros.h"
#include "kudu/util/test_util.h"
#include "kudu/util/threadpool.h"

DECLARE_int32(raft_heartbeat_interval_ms);
DECLARE_bool(enable_leader_failure_detection);

METRIC_DECLARE_entity(tablet);

using kudu::log::Log;
using kudu::log::LogEntryPB;
using kudu::log::LogOptions;
using kudu::log::LogReader;
using kudu::pb_util::SecureShortDebugString;
using std::atomic;
using std::nullopt;
using std::optional;
using std::shared_ptr;
using std::string;
using std::thread;
using std::unique_ptr;
using std::vector;
using strings::Substitute;
using strings::SubstituteAndAppend;

namespace kudu {
namespace consensus {

const char* kTestTablet = "TestTablet";

void DoNothing(const string& s) {
}

// Test suite for tests that focus on multiple peer interaction, but
// without integrating with other components, such as ops.
class RaftConsensusQuorumTest : public KuduTest {
 public:
  typedef vector<unique_ptr<LogEntryPB>> LogEntries;

  RaftConsensusQuorumTest()
      : clock_(Timestamp(1)),
        metric_entity_(METRIC_ENTITY_tablet.Instantiate(&metric_registry_, "raft-test")),
        schema_(GetSimpleTestSchema()) {
    options_.tablet_id = kTestTablet;
    FLAGS_enable_leader_failure_detection = false;
    CHECK_OK(ThreadPoolBuilder("raft").Build(&raft_pool_));
  }

  // Builds an initial configuration of 'num' elements.
  // All of the peers start as followers.
  void BuildInitialRaftConfigPB(int num) {
    config_ = BuildRaftConfigPB(num);
    config_.set_opid_index(kInvalidOpIdIndex);
    peers_.reset(new TestPeerMapManager(config_));
  }

  Status BuildFsManagersAndLogs(int num) {
    // Build the fsmanagers and logs
    for (int i = 0; i < num; i++) {
      parent_mem_trackers_.emplace_back(
          MemTracker::CreateTracker(-1, Substitute("peer-$0", i)));
      const auto& test_path = GetTestPath(Substitute("peer-$0-root", i));
      FsManagerOpts opts;
      opts.parent_mem_tracker = parent_mem_trackers_.back();
      opts.wal_root = test_path;
      opts.data_roots = { test_path };
      unique_ptr<FsManager> fs_manager(new FsManager(env_, opts));
      string tenant_name;
      string tenant_id;
      string encryption_key;
      string encryption_key_iv;
      string encryption_key_version;
      GetEncryptionKey(&tenant_name, &tenant_id, &encryption_key,
                       &encryption_key_iv, &encryption_key_version);
      if (tenant_name.empty() && encryption_key.empty()) {
        RETURN_NOT_OK(fs_manager->CreateInitialFileSystemLayout());
      } else if (tenant_name.empty()) {
        RETURN_NOT_OK(fs_manager->CreateInitialFileSystemLayout(nullopt,
                                                                nullopt,
                                                                nullopt,
                                                                encryption_key,
                                                                encryption_key_iv,
                                                                encryption_key_version));
      } else {
        RETURN_NOT_OK(fs_manager->CreateInitialFileSystemLayout(nullopt,
                                                                tenant_name,
                                                                tenant_id,
                                                                encryption_key,
                                                                encryption_key_iv,
                                                                encryption_key_version));
      }
      RETURN_NOT_OK(fs_manager->Open());

      scoped_refptr<Log> log;
      RETURN_NOT_OK(Log::Open(LogOptions(),
                              fs_manager.get(),
                              /*file_cache*/nullptr,
                              kTestTablet,
                              schema_,
                              0, // schema_version
                              /*metric_entity*/nullptr,
                              &log));
      logs_.emplace_back(std::move(log));
      fs_managers_.push_back(std::move(fs_manager));
    }
    return Status::OK();
  }

  // Builds a configuration of 'num' voters.
  RaftConfigPB BuildRaftConfigPB(int num) {
    RaftConfigPB raft_config;
    for (int i = 0; i < num; i++) {
      RaftPeerPB* peer_pb = raft_config.add_peers();
      peer_pb->set_member_type(RaftPeerPB::VOTER);
      peer_pb->set_permanent_uuid(fs_managers_[i]->uuid());
      HostPortPB* hp = peer_pb->mutable_last_known_addr();
      hp->set_host(Substitute("peer-$0.fake-domain-for-tests", i));
      hp->set_port(0);
    }
    return raft_config;
  }

  Status BuildPeers() {
    CHECK_EQ(config_.peers_size(), fs_managers_.size());
    for (int i = 0; i < config_.peers_size(); i++) {
      FsManager* fs = fs_managers_[i].get();
      scoped_refptr<ConsensusMetadataManager> cmeta_manager(
          new ConsensusMetadataManager(fs));

      RETURN_NOT_OK(cmeta_manager->Create(kTestTablet, config_, kMinimumTerm));

      RaftPeerPB* local_peer_pb;
      RETURN_NOT_OK(GetRaftConfigMember(&config_, fs->uuid(), &local_peer_pb));

      shared_ptr<RaftConsensus> peer;
      ServerContext ctx({ /*quiescing*/nullptr,
                          /*num_leaders*/nullptr,
                          raft_pool_.get() });
      RETURN_NOT_OK(RaftConsensus::Create(options_,
                                          config_.peers(i),
                                          std::move(cmeta_manager),
                                          std::move(ctx),
                                          &peer));
      peers_->AddPeer(config_.peers(i).permanent_uuid(), peer);
    }
    return Status::OK();
  }

  Status StartPeers() {
    ConsensusBootstrapInfo boot_info;

    //TestPeerMap all_peers = peers_->GetPeerMapCopy();
    for (int i = 0; i < config_.peers_size(); i++) {
      shared_ptr<RaftConsensus> peer;
      RETURN_NOT_OK(peers_->GetPeerByIdx(i, &peer));

      unique_ptr<PeerProxyFactory> proxy_factory(
          new LocalTestPeerProxyFactory(peers_.get()));
      unique_ptr<TimeManager> time_manager(
          new TimeManager(&clock_, Timestamp::kMin));
      unique_ptr<TestOpFactory> op_factory(
          new TestOpFactory(logs_[i].get()));
      op_factory->SetConsensus(peer.get());
      op_factories_.emplace_back(std::move(op_factory));

      RETURN_NOT_OK(peer->Start(
          boot_info,
          std::move(proxy_factory),
          logs_[i],
          nullptr,
          std::move(time_manager),
          op_factories_.back().get(),
          metric_entity_,
          &DoNothing));
    }
    return Status::OK();
  }

  Status BuildConfig(int num) {
    RETURN_NOT_OK(BuildFsManagersAndLogs(num));
    BuildInitialRaftConfigPB(num);
    RETURN_NOT_OK(BuildPeers());
    return Status::OK();
  }

  Status BuildAndStartConfig(int num) {
    RETURN_NOT_OK(BuildConfig(num));
    RETURN_NOT_OK(StartPeers());

    // Automatically elect the last node in the list.
    const int kLeaderIdx = num - 1;
    shared_ptr<RaftConsensus> leader;
    RETURN_NOT_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));
    RETURN_NOT_OK(leader->EmulateElectionForTests());
    return Status::OK();
  }

  LocalTestPeerProxy* GetLeaderProxyToPeer(int peer_idx, int leader_idx) {
    shared_ptr<RaftConsensus> follower;
    CHECK_OK(peers_->GetPeerByIdx(peer_idx, &follower));
    shared_ptr<RaftConsensus> leader;
    CHECK_OK(peers_->GetPeerByIdx(leader_idx, &leader));
    for (LocalTestPeerProxy* proxy : down_cast<LocalTestPeerProxyFactory*>(
        leader->peer_proxy_factory_.get())->GetProxies()) {
      if (proxy->GetTarget() == follower->peer_uuid()) {
        return proxy;
      }
    }
    CHECK(false) << "Proxy not found";
    return nullptr;
  }

  Status AppendDummyMessage(int peer_idx,
                            scoped_refptr<ConsensusRound>* round) {
    unique_ptr<ReplicateMsg> msg(new ReplicateMsg());
    msg->set_op_type(NO_OP);
    msg->mutable_noop_request();
    msg->set_timestamp(clock_.Now().ToUint64());

    shared_ptr<RaftConsensus> peer;
    CHECK_OK(peers_->GetPeerByIdx(peer_idx, &peer));

    // Use a latch in place of a op callback.
    unique_ptr<Synchronizer> sync(new Synchronizer());
    *round = peer->NewRound(std::move(msg), sync->AsStatusCallback());
    EmplaceOrDie(&syncs_, round->get(), std::move(sync));
    RETURN_NOT_OK_PREPEND(peer->Replicate(round->get()),
                          Substitute("Unable to replicate to peer $0", peer_idx));
    return Status::OK();
  }

  Status CommitDummyMessage(int peer_idx,
                            ConsensusRound* round,
                            shared_ptr<Synchronizer>* commit_sync = nullptr) {
    StatusCallback commit_callback;
    if (commit_sync != nullptr) {
      shared_ptr<Synchronizer> sync(std::make_shared<Synchronizer>());
      commit_callback = [sync](const Status& s) { sync->StatusCB(s); };
      *commit_sync = std::move(sync);
    } else {
      commit_callback = &DoNothingStatusCB;
    }

    CommitMsg msg;
    msg.set_op_type(NO_OP);
    msg.mutable_commited_op_id()->CopyFrom(round->id());
    CHECK_OK(logs_[peer_idx]->AsyncAppendCommit(msg, commit_callback));
    return Status::OK();
  }

  Status WaitForReplicate(ConsensusRound* round) {
    return FindOrDie(syncs_, round)->Wait();
  }

  Status TimedWaitForReplicate(ConsensusRound* round, const MonoDelta& delta) {
    return FindOrDie(syncs_, round)->WaitFor(delta);
  }

  void WaitForReplicateIfNotAlreadyPresent(const OpId& to_wait_for, int peer_idx) {
    shared_ptr<RaftConsensus> peer;
    CHECK_OK(peers_->GetPeerByIdx(peer_idx, &peer));
    while (true) {
      if (peer->queue_->GetLastOpIdInLog() >= to_wait_for) {
        return;
      }
      SleepFor(MonoDelta::FromMilliseconds(1));
    }
  }

  // Waits for an operation to be (database) committed in the replica at index
  // 'peer_idx'. If the operation was already committed this returns immediately.
  void WaitForCommitIfNotAlreadyPresent(int64_t to_wait_for,
                                        int peer_idx,
                                        int leader_idx) {
    MonoDelta timeout(MonoDelta::FromSeconds(10));
    MonoTime start(MonoTime::Now());

    shared_ptr<RaftConsensus> peer;
    CHECK_OK(peers_->GetPeerByIdx(peer_idx, &peer));

    int backoff_exp = 0;
    const int kMaxBackoffExp = 8;
    OpId committed = MinimumOpId();
    while (true) {
      optional<OpId> opt_committed = peer->GetLastOpId(COMMITTED_OPID);
      if (opt_committed) {
        committed = *opt_committed;
        if (committed.index() >= to_wait_for) {
          return;
        }
      }
      if (MonoTime::Now() > (start + timeout)) {
        break;
      }
      SleepFor(MonoDelta::FromMilliseconds(1LL << backoff_exp));
      backoff_exp = std::min(backoff_exp + 1, kMaxBackoffExp);
    }

    LOG(ERROR) << "Max timeout reached (" << timeout.ToString() << ") while waiting for commit of "
               << "op " << to_wait_for << " on replica. Last committed op on replica: "
               << committed.index() << ". Dumping state and quitting.";
    vector<string> lines;
    shared_ptr<RaftConsensus> leader;
    CHECK_OK(peers_->GetPeerByIdx(leader_idx, &leader));
    for (const string& line : lines) {
      LOG(ERROR) << line;
    }

    // Gather the replica and leader operations for printing
    LogEntries replica_ops;
    GatherLogEntries(peer_idx, logs_[peer_idx], &replica_ops);
    LogEntries leader_ops;
    GatherLogEntries(leader_idx, logs_[leader_idx], &leader_ops);
    SCOPED_TRACE(PrintOnError(replica_ops, Substitute("local peer ($0)", peer->peer_uuid())));
    SCOPED_TRACE(PrintOnError(leader_ops, Substitute("leader (peer-$0)", leader_idx)));
    FAIL() << "Replica did not commit.";
  }

  // Used in ReplicateSequenceOfMessages() to specify whether
  // we should wait for all replicas to have replicated the
  // sequence or just a majority.
  enum ReplicateWaitMode {
    WAIT_FOR_ALL_REPLICAS,
    WAIT_FOR_MAJORITY
  };

  // Used in ReplicateSequenceOfMessages() to specify whether
  // we should also commit the messages in the sequence
  enum CommitMode {
    DONT_COMMIT,
    COMMIT_ONE_BY_ONE
  };

  // Replicates a sequence of messages to the peer passed as leader.
  // Optionally waits for the messages to be replicated to followers.
  // 'last_op_id' is set to the id of the last replicated operation.
  // The operations are only committed if 'commit_one_by_one' is true.
  void ReplicateSequenceOfMessages(int seq_size,
                                   int leader_idx,
                                   ReplicateWaitMode wait_mode,
                                   CommitMode commit_mode,
                                   OpId* last_op_id,
                                   vector<scoped_refptr<ConsensusRound>>* rounds,
                                   shared_ptr<Synchronizer>* commit_sync = nullptr) {
    for (int i = 0; i < seq_size; i++) {
      scoped_refptr<ConsensusRound> round;
      ASSERT_OK(AppendDummyMessage(leader_idx, &round));
      ASSERT_OK(WaitForReplicate(round.get()));
      last_op_id->CopyFrom(round->id());
      if (commit_mode == COMMIT_ONE_BY_ONE) {
        ASSERT_OK(CommitDummyMessage(leader_idx, round.get(), commit_sync));
      }
      rounds->push_back(round);
    }

    if (wait_mode == WAIT_FOR_ALL_REPLICAS) {
      shared_ptr<RaftConsensus> leader;
      CHECK_OK(peers_->GetPeerByIdx(leader_idx, &leader));

      TestPeerMap all_peers = peers_->GetPeerMapCopy();
      int i = 0;
      for (const TestPeerMap::value_type& entry : all_peers) {
        if (entry.second->peer_uuid() != leader->peer_uuid()) {
          WaitForReplicateIfNotAlreadyPresent(*last_op_id, i);
        }
        i++;
      }
    }
  }

  void GatherLogEntries(int idx, const scoped_refptr<Log>& log,
                        LogEntries* entries) {
    ASSERT_OK(log->WaitUntilAllFlushed());
    ASSERT_OK(log->Close());
    shared_ptr<LogReader> log_reader;
    ASSERT_OK(log::LogReader::Open(fs_managers_[idx].get(),
                                   /*index*/nullptr,
                                   kTestTablet,
                                   metric_entity_.get(),
                                   /*file_cache*/nullptr,
                                   &log_reader));
    log::SegmentSequence segments;
    log_reader->GetSegmentsSnapshot(&segments);

    LogEntries ret;
    for (const log::SegmentSequence::value_type& entry : segments) {
      ASSERT_OK(entry->ReadEntries(&ret));
    }
    *entries = std::move(ret);
  }

  // Verifies that the replica's log match the leader's. This deletes the
  // peers (so we're sure that no further writes occur) and closes the logs
  // so it must be the very last thing to run, in a test.
  void VerifyLogs(int leader_idx, int first_replica_idx, int last_replica_idx) {
    // Wait for in-flight ops to be done. We're destroying the
    // peers next and leader ops won't be able to commit anymore.
    for (const auto& factory : op_factories_) {
      factory->WaitDone();
    }

    // Shut down all the peers.
    TestPeerMap all_peers = peers_->GetPeerMapCopy();
    for (const TestPeerMap::value_type& entry : all_peers) {
      entry.second->Shutdown();
    }

    LogEntries leader_entries;
    GatherLogEntries(leader_idx, logs_[leader_idx], &leader_entries);
    shared_ptr<RaftConsensus> leader;
    CHECK_OK(peers_->GetPeerByIdx(leader_idx, &leader));

    for (int replica_idx = first_replica_idx; replica_idx < last_replica_idx; replica_idx++) {
      LogEntries replica_entries;
      GatherLogEntries(replica_idx, logs_[replica_idx], &replica_entries);

      shared_ptr<RaftConsensus> replica;
      CHECK_OK(peers_->GetPeerByIdx(replica_idx, &replica));
      VerifyReplica(leader_entries,
                    replica_entries,
                    leader->peer_uuid(),
                    replica->peer_uuid());
    }
  }

  static void ExtractReplicateIds(const LogEntries& entries,
                                  vector<OpId>* ids) {
    ids->reserve(entries.size() / 2);
    for (const auto& entry : entries) {
      if (entry->has_replicate()) {
        ids->push_back(entry->replicate().id());
      }
    }
  }

  static void VerifyReplicateOrderMatches(const LogEntries& leader_entries,
                                          const LogEntries& replica_entries) {
    vector<OpId> leader_ids, replica_ids;
    ExtractReplicateIds(leader_entries, &leader_ids);
    ExtractReplicateIds(replica_entries, &replica_ids);
    ASSERT_EQ(leader_ids.size(), replica_ids.size());
    for (int i = 0; i < leader_ids.size(); i++) {
      ASSERT_EQ(SecureShortDebugString(leader_ids[i]),
                SecureShortDebugString(replica_ids[i]));
    }
  }

  static void VerifyNoCommitsBeforeReplicates(const LogEntries& entries) {
    // OpId equals functor for std::unordered_map.
    struct OpIdEqualsFunctor {
      bool operator()(const OpId& lhs, const OpId& rhs) const {
        return lhs == rhs;
      }
    };

    // OpId hash functor for std::unordered_map.
    struct OpIdHashFunctor {
      size_t operator()(const OpId& id) const {
        return (id.term() + 31) ^ id.index();
      }
    };

    std::unordered_set<OpId, OpIdHashFunctor, OpIdEqualsFunctor> replication_ops;
    for (const auto& entry : entries) {
      if (entry->has_replicate()) {
        ASSERT_TRUE(InsertIfNotPresent(&replication_ops, entry->replicate().id()))
          << "REPLICATE op id showed up twice: " << SecureShortDebugString(*entry);
      } else if (entry->has_commit()) {
        ASSERT_EQ(1, replication_ops.erase(entry->commit().commited_op_id()))
          << "COMMIT came before associated REPLICATE: " << SecureShortDebugString(*entry);
      }
    }
  }

  static void VerifyReplica(const LogEntries& leader_entries,
                            const LogEntries& replica_entries,
                            const string& leader_name,
                            const string& replica_name) {
    SCOPED_TRACE(PrintOnError(leader_entries, Substitute("Leader: $0", leader_name)));
    SCOPED_TRACE(PrintOnError(replica_entries, Substitute("Replica: $0", replica_name)));

    // Check that the REPLICATE messages come in the same order on both nodes.
    VerifyReplicateOrderMatches(leader_entries, replica_entries);

    // Check that no COMMIT precedes its related REPLICATE on both the replica
    // and leader.
    VerifyNoCommitsBeforeReplicates(replica_entries);
    VerifyNoCommitsBeforeReplicates(leader_entries);
  }

  static string PrintOnError(const LogEntries& replica_entries,
                             const string& replica_id) {
    string ret;
    SubstituteAndAppend(&ret, "$1 log entries for replica $0:\n",
                        replica_id, replica_entries.size());
    for (const auto& replica_entry : replica_entries) {
      StrAppend(&ret, "Replica log entry: ", SecureShortDebugString(*replica_entry), "\n");
    }
    return ret;
  }

  // Read the ConsensusMetadata for the given peer from disk.
  scoped_refptr<ConsensusMetadata> ReadConsensusMetadataFromDisk(int peer_index) {
    FsManager* fs = fs_managers_[peer_index].get();
    scoped_refptr<ConsensusMetadata> cmeta;
    CHECK_OK(ConsensusMetadata::Load(fs, kTestTablet, fs->uuid(), &cmeta));
    return cmeta;
  }

  // Assert that the durable term == term and that the peer that got the vote == voted_for.
  void AssertDurableTermAndVote(int peer_index, int64_t term, const std::string& voted_for) {
    scoped_refptr<ConsensusMetadata> cmeta = ReadConsensusMetadataFromDisk(peer_index);
    ASSERT_EQ(term, cmeta->current_term());
    ASSERT_EQ(voted_for, cmeta->voted_for());
  }

  // Assert that the durable term == term and that the peer has not yet voted.
  void AssertDurableTermWithoutVote(int peer_index, int64_t term) {
    scoped_refptr<ConsensusMetadata> cmeta = ReadConsensusMetadataFromDisk(peer_index);
    ASSERT_EQ(term, cmeta->current_term());
    ASSERT_FALSE(cmeta->has_voted_for());
  }

  // Build an Update() request as if it were sent by 'leader' to 'follower'
  // in term 'caller_term', carrying NO_OP ops of term 'ops_term' with indexes
  // in the range ['first_idx', 'last_idx'].
  ConsensusRequestPB MakeUpdateRequest(const shared_ptr<RaftConsensus>& follower,
                                       const shared_ptr<RaftConsensus>& leader,
                                       int64_t caller_term,
                                       const OpId& preceding_id,
                                       int64_t ops_term,
                                       int64_t first_idx,
                                       int64_t last_idx) {
    ConsensusRequestPB req;
    req.set_tablet_id(kTestTablet);
    req.set_dest_uuid(follower->peer_uuid());
    req.set_caller_uuid(leader->peer_uuid());
    req.set_caller_term(caller_term);
    *req.mutable_preceding_id() = preceding_id;
    req.set_committed_index(0);
    req.set_all_replicated_index(0);
    req.set_last_idx_appended_to_leader(last_idx);
    for (int64_t idx = first_idx; idx <= last_idx; ++idx) {
      ReplicateMsg* replicate = req.add_ops();
      *replicate->mutable_id() = MakeOpId(ops_term, idx);
      replicate->set_timestamp(clock_.Now().ToUint64());
      replicate->set_op_type(NO_OP);
      replicate->mutable_noop_request();
    }
    return req;
  }

 protected:
  ConsensusOptions options_;
  RaftConfigPB config_;
  OpId initial_id_;
  vector<shared_ptr<MemTracker>> parent_mem_trackers_;
  vector<unique_ptr<FsManager>> fs_managers_;
  vector<scoped_refptr<Log> > logs_;
  unique_ptr<ThreadPool> raft_pool_;
  unique_ptr<TestPeerMapManager> peers_;
  vector<unique_ptr<TestOpFactory>> op_factories_;
  clock::LogicalClock clock_;
  MetricRegistry metric_registry_;
  scoped_refptr<MetricEntity> metric_entity_;
  const Schema schema_;
  std::unordered_map<ConsensusRound*, unique_ptr<Synchronizer>> syncs_;
};

// Tests Replicate/Commit a single message through the leader.
TEST_F(RaftConsensusQuorumTest, TestFollowersReplicateAndCommitMessage) {
  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;
  vector<scoped_refptr<ConsensusRound>> rounds;
  shared_ptr<Synchronizer> commit_sync;
  NO_FATALS(ReplicateSequenceOfMessages(
      1, kLeaderIdx, WAIT_FOR_ALL_REPLICAS, DONT_COMMIT,
      &last_op_id, &rounds, &commit_sync));

  // Commit the operation
  ASSERT_OK(CommitDummyMessage(kLeaderIdx, rounds[0].get(), &commit_sync));

  // Wait for everyone to commit the operations.

  // We need to make sure the CommitMsg lands on the leaders log or the
  // verification will fail. Since CommitMsgs are appended to the replication
  // queue there is a scenario where they land in the followers log before
  // landing on the leader's log. However we know that they are durable
  // on the leader when the commit callback is triggered.
  // We thus wait for the commit callback to trigger, ensuring durability
  // on the leader and then for the commits to be present on the replicas.
  ASSERT_OK(commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower1Idx, kLeaderIdx);
  VerifyLogs(2, 0, 1);
}

// Tests Replicate/Commit a sequence of messages through the leader.
// First a sequence of replicates and then a sequence of commits.
TEST_F(RaftConsensusQuorumTest, TestFollowersReplicateAndCommitSequence) {
  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  int seq_size = AllowSlowTests() ? 1000 : 100;

  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;
  vector<scoped_refptr<ConsensusRound>> rounds;
  shared_ptr<Synchronizer> commit_sync;

  NO_FATALS(ReplicateSequenceOfMessages(
      seq_size, kLeaderIdx, WAIT_FOR_ALL_REPLICAS, DONT_COMMIT,
      &last_op_id, &rounds, &commit_sync));

  // Commit the operations, but wait for the replicates to finish first
  for (const scoped_refptr<ConsensusRound>& round : rounds) {
    ASSERT_OK(CommitDummyMessage(kLeaderIdx, round.get(), &commit_sync));
  }

  // See comment at the end of TestFollowersReplicateAndCommitMessage
  // for an explanation on this waiting sequence.
  ASSERT_OK(commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower1Idx, kLeaderIdx);
  VerifyLogs(2, 0, 1);
}

TEST_F(RaftConsensusQuorumTest, TestConsensusContinuesIfAMinorityFallsBehind) {
  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_replicate;
  vector<scoped_refptr<ConsensusRound>> rounds;
  {
    // lock one of the replicas down by obtaining the state lock
    // and never letting it go.
    shared_ptr<RaftConsensus> follower0;
    CHECK_OK(peers_->GetPeerByIdx(kFollower0Idx, &follower0));

    std::lock_guard l(follower0->lock_);

    // If the locked replica would stop consensus we would hang here
    // as we wait for operations to be replicated to a majority.
    NO_FATALS(ReplicateSequenceOfMessages(
        10, kLeaderIdx, WAIT_FOR_MAJORITY, COMMIT_ONE_BY_ONE,
        &last_replicate, &rounds));

    // Follower 1 should be fine (Were we to wait for follower0's replicate
    // this would hang here). We know he must have replicated but make sure
    // by calling Wait().
    WaitForReplicateIfNotAlreadyPresent(last_replicate, kFollower1Idx);
    WaitForCommitIfNotAlreadyPresent(last_replicate.index(), kFollower1Idx, kLeaderIdx);
  }

  // After we let the lock go the remaining follower should get up-to-date
  WaitForReplicateIfNotAlreadyPresent(last_replicate, kFollower0Idx);
  WaitForCommitIfNotAlreadyPresent(last_replicate.index(), kFollower0Idx, kLeaderIdx);
  VerifyLogs(2, 0, 1);
}

TEST_F(RaftConsensusQuorumTest, TestConsensusStopsIfAMajorityFallsBehind) {
  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;

  scoped_refptr<ConsensusRound> round;
  {
    // lock two of the replicas down by obtaining the state locks
    // and never letting them go.
    shared_ptr<RaftConsensus> follower0;
    CHECK_OK(peers_->GetPeerByIdx(kFollower0Idx, &follower0));
    std::lock_guard l_0(follower0->lock_);

    shared_ptr<RaftConsensus> follower1;
    CHECK_OK(peers_->GetPeerByIdx(kFollower1Idx, &follower1));
    std::lock_guard l_1(follower1->lock_);

    // Append a single message to the queue
    ASSERT_OK(AppendDummyMessage(kLeaderIdx, &round));
    last_op_id.CopyFrom(round->id());
    // This should timeout.
    Status status = TimedWaitForReplicate(round.get(), MonoDelta::FromMilliseconds(500));
    ASSERT_TRUE(status.IsTimedOut());
  }

  // After we release the locks the operation should replicate to all replicas
  // and we commit.
  ASSERT_OK(WaitForReplicate(round.get()));
  ASSERT_OK(CommitDummyMessage(kLeaderIdx, round.get()));

  // Assert that everything was ok
  WaitForReplicateIfNotAlreadyPresent(last_op_id, kFollower0Idx);
  WaitForReplicateIfNotAlreadyPresent(last_op_id, kFollower1Idx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower1Idx, kLeaderIdx);
  VerifyLogs(2, 0, 1);
}

// If some communication error happens the leader will resend the request to the
// peers. This tests that the peers handle repeated requests.
TEST_F(RaftConsensusQuorumTest, TestReplicasHandleCommunicationErrors) {
  SKIP_IF_SLOW_NOT_ALLOWED();

  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;

  // Append a dummy message, with faults injected on the first attempt
  // to send the message.
  scoped_refptr<ConsensusRound> round;
  GetLeaderProxyToPeer(kFollower0Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
  GetLeaderProxyToPeer(kFollower1Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
  ASSERT_OK(AppendDummyMessage(kLeaderIdx, &round));

  // We should successfully replicate it due to retries.
  ASSERT_OK(WaitForReplicate(round.get()));

  GetLeaderProxyToPeer(kFollower0Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
  GetLeaderProxyToPeer(kFollower1Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
  ASSERT_OK(CommitDummyMessage(kLeaderIdx, round.get()));

  // The commit should eventually reach both followers as well.
  last_op_id = round->id();
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower1Idx, kLeaderIdx);

  // Append a sequence of messages, and keep injecting errors into the
  // replica proxies.
  vector<scoped_refptr<ConsensusRound>> rounds;
  shared_ptr<Synchronizer> commit_sync;
  for (int i = 0; i < 100; i++) {
    scoped_refptr<ConsensusRound> round;
    ASSERT_OK(AppendDummyMessage(kLeaderIdx, &round));
    ConsensusRound* round_ptr = round.get();
    last_op_id.CopyFrom(round->id());
    rounds.push_back(round);

    // inject comm faults
    if (i % 2 == 0) {
      GetLeaderProxyToPeer(kFollower0Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
    } else {
      GetLeaderProxyToPeer(kFollower1Idx, kLeaderIdx)->InjectCommFaultLeaderSide();
    }

    ASSERT_OK(WaitForReplicate(round_ptr));
    ASSERT_OK(CommitDummyMessage(kLeaderIdx, round_ptr, &commit_sync));
  }

  // Assert last operation was correctly replicated and committed.
  WaitForReplicateIfNotAlreadyPresent(last_op_id, kFollower0Idx);
  WaitForReplicateIfNotAlreadyPresent(last_op_id, kFollower1Idx);

  // See comment at the end of TestFollowersReplicateAndCommitMessage
  // for an explanation on this waiting sequence.
  ASSERT_OK(commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), kFollower1Idx, kLeaderIdx);
  VerifyLogs(2, 0, 1);
}

// In this test we test the ability of the leader to send heartbeats
// to replicas by simply pushing nothing after the configuration round
// and still expecting for the replicas' Update() method to be called.
TEST_F(RaftConsensusQuorumTest, TestLeaderHeartbeats) {
  // Constants with the indexes of peers with certain roles,
  // since peers don't change roles in this test.
  const int kFollower0Idx = 0;
  const int kFollower1Idx = 1;
  const int kLeaderIdx = 2;

  ASSERT_OK(BuildConfig(3));

  shared_ptr<RaftConsensus> follower0;
  CHECK_OK(peers_->GetPeerByIdx(kFollower0Idx, &follower0));
  shared_ptr<RaftConsensus> follower1;
  CHECK_OK(peers_->GetPeerByIdx(kFollower1Idx, &follower1));

  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> leader;
  CHECK_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));
  ASSERT_OK(leader->EmulateElectionForTests());

  // Wait for the config round to get committed and count the number
  // of update calls, calls after that will be heartbeats.
  OpId config_round;
  config_round.set_term(1);
  config_round.set_index(1);
  WaitForCommitIfNotAlreadyPresent(config_round.index(), kFollower0Idx, kLeaderIdx);
  WaitForCommitIfNotAlreadyPresent(config_round.index(), kFollower1Idx, kLeaderIdx);

  int repl0_init_count = follower0->update_calls_for_tests();
  int repl1_init_count = follower1->update_calls_for_tests();

  // Now wait for about 4 times the heartbeat period; the counters
  // should have increased between 3 to 8 times.
  //
  // Why the variance? Heartbeat timing is jittered such that the period
  // between heartbeats can be anywhere from 3/4 to 5/4 the interval.
  SleepFor(MonoDelta::FromMilliseconds(FLAGS_raft_heartbeat_interval_ms * 4LL));

  int repl0_final_count = follower0->update_calls_for_tests();
  int repl1_final_count = follower1->update_calls_for_tests();

  ASSERT_GE(repl0_final_count - repl0_init_count, 3);
  ASSERT_LE(repl0_final_count - repl0_init_count, 8);
  ASSERT_GE(repl1_final_count - repl1_init_count, 3);
  ASSERT_LE(repl1_final_count - repl1_init_count, 8);

  VerifyLogs(2, 0, 1);
}

// A newly elected leader must replicate its NO_OP right away rather than on
// its first heartbeat as until then MVCC clean time isn't initialized and the
// tablet's replicas reject scans. With a heartbeat interval far longer than
// the commit wait below the NO_OP can only get committed in time if the leader
// sends it on becoming leader.
TEST_F(RaftConsensusQuorumTest, TestNewLeaderReplicatesNoOpWithoutHeartbeat) {
  constexpr int kFollower0Idx = 0;
  constexpr int kFollower1Idx = 1;
  constexpr int kLeaderIdx = 2;
  FLAGS_raft_heartbeat_interval_ms = 60 * 1000;

  ASSERT_OK(BuildAndStartConfig(3));

  // The initial config isn't a log entry (its opid_index is kInvalidOpIdIndex),
  // so the NO_OP of the leader's term is the first op in the log.
  constexpr int64_t kNoOpIndex = 1;
  NO_FATALS(WaitForCommitIfNotAlreadyPresent(kNoOpIndex, kLeaderIdx, kLeaderIdx));
  NO_FATALS(WaitForCommitIfNotAlreadyPresent(kNoOpIndex, kFollower0Idx, kLeaderIdx));
  NO_FATALS(WaitForCommitIfNotAlreadyPresent(kNoOpIndex, kFollower1Idx, kLeaderIdx));

  // Make sure the op committed above is the NO_OP and not some other op. The
  // next op replicated by the leader must directly follow it.
  scoped_refptr<ConsensusRound> round;
  ASSERT_OK(AppendDummyMessage(kLeaderIdx, &round));
  ASSERT_OK(WaitForReplicate(round.get()));
  ASSERT_OK(CommitDummyMessage(kLeaderIdx, round.get()));
  ASSERT_EQ(kNoOpIndex + 1, round->id().index());
  WaitForReplicateIfNotAlreadyPresent(round->id(), kFollower0Idx);
  WaitForReplicateIfNotAlreadyPresent(round->id(), kFollower1Idx);

  VerifyLogs(kLeaderIdx, kFollower0Idx, kFollower1Idx);
}

// After creating the initial configuration, this test writes a small sequence
// of messages to the initial leader. It then shuts down the current
// leader, makes another peer become leader and writes a sequence of
// messages to it. The new leader and the follower should agree on the
// sequence of messages.
TEST_F(RaftConsensusQuorumTest, TestLeaderElectionWithQuiescedQuorum) {
  const int kInitialNumPeers = 5;
  ASSERT_OK(BuildAndStartConfig(kInitialNumPeers));

  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;

  // Loop twice, successively shutting down the previous leader.
  for (int current_config_size = kInitialNumPeers;
       current_config_size >= kInitialNumPeers - 1;
       current_config_size--) {
    NO_FATALS(ReplicateSequenceOfMessages(
        10, current_config_size - 1, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
        &last_op_id, &rounds, &last_commit_sync));

    // Make sure the last operation is committed everywhere
    ASSERT_OK(last_commit_sync->Wait());
    for (int i = 0; i < current_config_size - 1; i++) {
      WaitForCommitIfNotAlreadyPresent(last_op_id.index(), i, current_config_size - 1);
    }

    // Now shutdown the current leader.
    LOG(INFO) << "Shutting down current leader with index " << (current_config_size - 1);
    shared_ptr<RaftConsensus> current_leader;
    CHECK_OK(peers_->GetPeerByIdx(current_config_size - 1, &current_leader));
    current_leader->Shutdown();
    peers_->RemovePeer(current_leader->peer_uuid());

    // ... and make the peer before it become leader.
    shared_ptr<RaftConsensus> new_leader;
    CHECK_OK(peers_->GetPeerByIdx(current_config_size - 2, &new_leader));

    // This will force an election in which we expect to make the last
    // non-shutdown peer in the list become leader.
    int64_t flush_count_before =
        new_leader->consensus_metadata_for_tests()->flush_count_for_tests();
    LOG(INFO) << "Running election for future leader with index " << (current_config_size - 1);
    ASSERT_OK(new_leader->StartElection(RaftConsensus::ELECT_EVEN_IF_LEADER_IS_ALIVE,
                                        RaftConsensus::EXTERNAL_REQUEST));
    ASSERT_OK(new_leader->WaitUntilLeader(MonoDelta::FromSeconds(15)));
    LOG(INFO) << "Election won";
    int64_t flush_count_after =
        new_leader->consensus_metadata_for_tests()->flush_count_for_tests();
    ASSERT_EQ(flush_count_after, flush_count_before + 1)
        << "Expected only one consensus metadata flush for a leader election";

    // ... replicating a set of messages to the new leader should now be possible.
    NO_FATALS(ReplicateSequenceOfMessages(
        10, current_config_size - 2, WAIT_FOR_MAJORITY, COMMIT_ONE_BY_ONE,
        &last_op_id, &rounds, &last_commit_sync));

    // Make sure the last operation is committed everywhere
    ASSERT_OK(last_commit_sync->Wait());
    for (int i = 0; i < current_config_size - 2; i++) {
      WaitForCommitIfNotAlreadyPresent(last_op_id.index(), i, current_config_size - 2);
    }
  }
  // We can only verify the logs of the peers that were not killed, due to the
  // old leaders being out-of-date now.
  VerifyLogs(2, 0, 1);
}

TEST_F(RaftConsensusQuorumTest, TestReplicasEnforceTheLogMatchingProperty) {
  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      10, 2, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds, &last_commit_sync));

  // Make sure the last operation is committed everywhere
  ASSERT_OK(last_commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 0, 2);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 1, 2);

  // Now replicas should only accept operations with
  // 'last_id' as the preceding id.
  ConsensusRequestPB req;
  ConsensusResponsePB resp;

  shared_ptr<RaftConsensus> leader;
  CHECK_OK(peers_->GetPeerByIdx(2, &leader));

  shared_ptr<RaftConsensus> follower;
  CHECK_OK(peers_->GetPeerByIdx(0, &follower));

  req.set_caller_uuid(leader->peer_uuid());
  req.set_caller_term(last_op_id.term());
  req.mutable_preceding_id()->CopyFrom(last_op_id);
  req.set_committed_index(last_op_id.index());
  req.set_all_replicated_index(0);

  // Send a request with the next index.
  ReplicateMsg* replicate = req.add_ops();
  replicate->set_timestamp(clock_.Now().ToUint64());
  OpId* id = replicate->mutable_id();
  id->set_term(last_op_id.term());
  id->set_index(last_op_id.index() + 1);
  replicate->set_op_type(NO_OP);

  // Since the req adds the next op, the leader must have also appended it.
  req.set_last_idx_appended_to_leader(id->index());

  // Appending this message to peer0 should work and update
  // its 'last_received' to 'id'.
  ASSERT_OK(follower->Update(&req, &resp));
  ASSERT_EQ(resp.status().last_received(), *id);
  ASSERT_EQ(0, follower->queue_->metrics_.num_ops_behind_leader->value());

  // Now skip one message in the same term. The replica should
  // complain with the right error message.
  req.mutable_preceding_id()->set_index(id->index() + 1);
  id->set_index(id->index() + 2);
  // Appending this message to peer0 should return a Status::OK
  // but should contain an error referring to the log matching property.
  ASSERT_OK(follower->Update(&req, &resp));
  ASSERT_TRUE(resp.has_status());
  ASSERT_TRUE(resp.status().has_error());
  ASSERT_EQ(ConsensusErrorPB::PRECEDING_ENTRY_DIDNT_MATCH, resp.status().error().code());
  ASSERT_STR_CONTAINS(resp.status().error().status().message(),
                      "Log matching property violated");
}

// Test that RequestVote performs according to "spec".
TEST_F(RaftConsensusQuorumTest, TestRequestVote) {
  ASSERT_OK(BuildAndStartConfig(3));

  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      10, 2, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds, &last_commit_sync));

  // Make sure the last operation is committed everywhere
  ASSERT_OK(last_commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 0, 2);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 1, 2);

  // Ensure last-logged OpId is > (0,0).
  ASSERT_LT(MinimumOpId(), last_op_id);

  const int kPeerIndex = 1;
  shared_ptr<RaftConsensus> peer;
  CHECK_OK(peers_->GetPeerByIdx(kPeerIndex, &peer));
  auto flush_count = [&]() {
    return peer->consensus_metadata_for_tests()->flush_count_for_tests();
  };

  VoteRequestPB request;
  request.set_tablet_id(kTestTablet);
  request.mutable_candidate_status()->mutable_last_received()->CopyFrom(last_op_id);

  // Test that the replica won't vote since it has recently heard from
  // a valid leader.
  int flush_count_before = flush_count();
  VoteResponsePB response;
  request.set_candidate_uuid(fs_managers_[0]->uuid());
  request.set_candidate_term(last_op_id.term() + 1);
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_FALSE(response.vote_granted());
  ASSERT_EQ(ConsensusErrorPB::LEADER_IS_ALIVE, response.consensus_error().code());
  ASSERT_EQ(0, flush_count() - flush_count_before)
      << "A rejected vote should not flush metadata";

  // Test that replicas only vote yes for a single peer per term.

  // Indicate that replicas should vote even if they think another leader is alive.
  // This will allow the rest of the requests in the test to go through.
  flush_count_before = flush_count();
  request.set_ignore_live_leader(true);
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_TRUE(response.vote_granted());
  ASSERT_EQ(last_op_id.term() + 1, response.responder_term());
  NO_FATALS(AssertDurableTermAndVote(kPeerIndex, last_op_id.term() + 1,
                                     fs_managers_[0]->uuid()));
  ASSERT_EQ(1, flush_count() - flush_count_before)
      << "A granted vote should flush only once";

  // Ensure we get same response for same term and same UUID.
  response.Clear();
  flush_count_before = flush_count();
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_TRUE(response.vote_granted());
  ASSERT_EQ(0, flush_count() - flush_count_before)
      << "Confirming a previous vote should not flush";

  // Ensure we get a "no" for a different candidate UUID for that term.
  flush_count_before = flush_count();
  response.Clear();
  request.set_candidate_uuid(fs_managers_[2]->uuid());
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_FALSE(response.vote_granted());
  ASSERT_TRUE(response.has_consensus_error());
  ASSERT_EQ(ConsensusErrorPB::ALREADY_VOTED, response.consensus_error().code());
  ASSERT_EQ(last_op_id.term() + 1, response.responder_term());
  NO_FATALS(AssertDurableTermAndVote(kPeerIndex, last_op_id.term() + 1,
                                     fs_managers_[0]->uuid()));
  ASSERT_EQ(0, flush_count() - flush_count_before)
      << "Rejected votes for same term should not flush";

  //
  // Test that replicas refuse votes for an old term.
  //

  // Increase the term of our candidate, which will cause the voter replica to
  // increase its own term to match.
  flush_count_before = flush_count();
  request.set_candidate_uuid(fs_managers_[0]->uuid());
  request.set_candidate_term(last_op_id.term() + 2);
  response.Clear();
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_TRUE(response.vote_granted());
  ASSERT_EQ(last_op_id.term() + 2, response.responder_term());
  NO_FATALS(AssertDurableTermAndVote(kPeerIndex, last_op_id.term() + 2,
                                     fs_managers_[0]->uuid()));
  ASSERT_EQ(1, flush_count() - flush_count_before)
      << "Accepted votes with increased term should flush once";

  // Now try the old term.
  // Note: Use the peer who "won" the election on the previous term (peer 0),
  // although in practice the impl does not store historical vote data.
  flush_count_before = flush_count();
  request.set_candidate_term(last_op_id.term() + 1);
  response.Clear();
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_FALSE(response.vote_granted());
  ASSERT_TRUE(response.has_consensus_error());
  ASSERT_EQ(ConsensusErrorPB::INVALID_TERM, response.consensus_error().code());
  ASSERT_EQ(last_op_id.term() + 2, response.responder_term());
  NO_FATALS(AssertDurableTermAndVote(kPeerIndex, last_op_id.term() + 2,
                                     fs_managers_[0]->uuid()));
  ASSERT_EQ(0, flush_count() - flush_count_before)
      << "Rejected votes for old terms should not flush";

  // Ensure that replicas don't change term or flush any metadata for a pre-election
  // request, even when they vote "yes".
  flush_count_before = flush_count();
  request.set_candidate_term(last_op_id.term() + 3);
  request.set_is_pre_election(true);
  response.Clear();
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_TRUE(response.vote_granted());
  ASSERT_FALSE(response.has_consensus_error());
  ASSERT_EQ(last_op_id.term() + 2, response.responder_term());
  NO_FATALS(AssertDurableTermAndVote(kPeerIndex, last_op_id.term() + 2,
                                     fs_managers_[0]->uuid()));
  ASSERT_EQ(0, flush_count() - flush_count_before)
      << "Pre-elections should not flush";
  request.set_is_pre_election(false);

  //
  // Ensure replicas vote no for an old op index.
  //

  flush_count_before = flush_count();
  request.set_candidate_uuid(fs_managers_[0]->uuid());
  request.set_candidate_term(last_op_id.term() + 3);
  request.mutable_candidate_status()->mutable_last_received()->CopyFrom(MinimumOpId());
  response.Clear();
  ASSERT_OK(peer->RequestVote(&request,
                              TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
                              &response));
  ASSERT_FALSE(response.vote_granted());
  ASSERT_TRUE(response.has_consensus_error());
  ASSERT_EQ(ConsensusErrorPB::LAST_OPID_TOO_OLD, response.consensus_error().code());
  ASSERT_EQ(last_op_id.term() + 3, response.responder_term());
  NO_FATALS(AssertDurableTermWithoutVote(kPeerIndex, last_op_id.term() + 3));
  ASSERT_EQ(1, flush_count() - flush_count_before)
      << "Rejected votes for old op index but new term should flush once.";


  // Send a "heartbeat" to the peer. It should be rejected.
  ConsensusRequestPB req;
  req.set_caller_term(last_op_id.term());
  req.set_caller_uuid(fs_managers_[0]->uuid());
  req.set_committed_index(last_op_id.index());
  req.set_all_replicated_index(0);
  ConsensusResponsePB res;
  Status s = peer->Update(&req, &res);
  ASSERT_EQ(last_op_id.term() + 3, res.responder_term());
  ASSERT_TRUE(res.status().has_error());
  ASSERT_EQ(ConsensusErrorPB::INVALID_TERM, res.status().error().code());
  LOG(INFO) << "Follower rejected old heartbeat, as expected: " << SecureShortDebugString(res);
}

// Verify that a duplicate RequestVote from the same candidate in the same term
// (with 'yes' vote already granted), arriving while cmeta flush is pending,
// does not complete until information on the first vote request is persisted
// on disk.
TEST_F(RaftConsensusQuorumTest, DuplicateRequestVoteWhileCmetaFlushPending) {
  constexpr int kNumReplicas = 3;
  ASSERT_OK(BuildAndStartConfig(kNumReplicas));

  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      5, 2, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds, &last_commit_sync));
  ASSERT_OK(last_commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 0, 2);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 1, 2);

  constexpr int kPeerIndex = 1;
  shared_ptr<RaftConsensus> peer;
  ASSERT_OK(peers_->GetPeerByIdx(kPeerIndex, &peer));

  const auto flush_count = [&]() {
    return peer->consensus_metadata_for_tests()->flush_count_for_tests();
  };

  CountDownLatch allow_blocker_to_finish(1);
  atomic<bool> blocker_has_run(false);
  // Inject a blocking task onto the serial cmeta flush pool token. This
  // simulates a flush that has been scheduled on the token but has not yet
  // completed. Because the token is serial, any task submitted after this
  // blocker must wait until the blocker finishes.
  ASSERT_OK(peer->cmeta_flush_pool_token_->Submit(
      [&allow_blocker_to_finish, &blocker_has_run]() {
        allow_blocker_to_finish.Wait(); // block
        blocker_has_run = true;
      }
  ));

  const auto next_term = last_op_id.term() + 1;
  VoteRequestPB request;
  request.set_tablet_id(kTestTablet);
  request.mutable_candidate_status()->mutable_last_received()->CopyFrom(last_op_id);
  request.set_candidate_uuid(fs_managers_[0]->uuid());
  request.set_candidate_term(next_term);
  request.set_ignore_live_leader(true);

  const int64_t flush_count_before = flush_count();

  VoteResponsePB first_vote_response;
  Status first_vote_result = Status::IllegalState("");
  optional<Synchronizer> first_vote_sync;
  thread initial_vote_thread([&] {
    // Send vote request for next term: RequestVote() synchronously waits
    // for the flush before returning, so this thread is stuck waiting
    // on the blocker task scheduled on the serial pool token.
    first_vote_result = peer->RequestVoteImpl(
        &request,
        TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
        &first_vote_response,
        &first_vote_sync);
  });
  auto vote_thread_cleanup = MakeScopedCleanup([&]{
    allow_blocker_to_finish.CountDown();
    initial_vote_thread.join();
  });

  // Let the first vote request to be sent in a separate thread above, and
  // make sure it has been processed up to the point where the new term
  // is established in the Raft consensus runtime. Setup a deadline to bail out
  // if something goes wrong.
  const auto deadline = MonoTime::Now() + MonoDelta::FromSeconds(60);
  while (peer->CurrentTerm() < next_term) {
    SleepFor(MonoDelta::FromMilliseconds(10));
    ASSERT_LT(MonoTime::Now(), deadline)
        << "timed out waiting for first vote request start processing";
  }

  // No progress on the vote request is expected at this time.
  ASSERT_EQ(flush_count_before, flush_count());
  ASSERT_FALSE(blocker_has_run);

  // Send the same request again. It shouldn't block and should return
  // Status::OK() right away, but waiting on 'same_vote_sync' should block
  // since the original cmeta flush task isn't run yet because of the
  // blocking task scheduler earlier.
  {
    VoteResponsePB response;
    optional<Synchronizer> same_vote_sync;
    ASSERT_OK(peer->RequestVoteImpl(
        &request,
        TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
        &response,
        &same_vote_sync));
    ASSERT_TRUE(response.vote_granted());
    ASSERT_TRUE(same_vote_sync.has_value());
    ASSERT_TRUE(same_vote_sync->WaitFor(
        MonoDelta::FromMilliseconds(100)).IsTimedOut());

    // Release the blocker. The pool thread finishes the blocking task,
    // setting 'blocker_has_run', allowing flushing cmeta for the very first
    // vote request, unblocking it. Right after that, the second request's
    // same_vote_sync should be notified, so wait on same_vote_sync below
    // succeeds.
    allow_blocker_to_finish.CountDown();

    // Now the synchronizer must complete successfully. A time-bounded wait
    // (i.e. WaitFor()) is used to assert on non-timeout condition. Its time
    // interval provides good enough margin to allow for progress of other
    // threads, and the assertion triggers in 60 seconds if something goes
    // wrong, instead of hanging indefinitely.
    ASSERT_OK(same_vote_sync->WaitFor(MonoDelta::FromSeconds(60)));
  }

  // There should be one extra flush on persisting information
  // on the granted 'yes' vote.
  ASSERT_TRUE(blocker_has_run);
  const auto flush_count_after_vote = flush_count();
  ASSERT_EQ(flush_count_before + 1, flush_count_after_vote);

  // Check the results of the very first RequestVote() call:
  //   1) it should succeed with 'yes' vote granted
  //   2) it shouldn't fill in the synchronizer
  vote_thread_cleanup.run();
  ASSERT_OK(first_vote_result);
  ASSERT_TRUE(first_vote_response.vote_granted());
  ASSERT_FALSE(first_vote_sync.has_value());

  NO_FATALS(AssertDurableTermAndVote(
      kPeerIndex, next_term, fs_managers_[0]->uuid()));

  // Send a duplicate RequestVote() request for the same candidate and term
  // once again. This should return immediately since there isn't a pending
  // vote request for the same term from the same peer. No synchronizer
  // should be provided with the 'same_vote_sync' out parameter.
  {
    VoteResponsePB response;
    optional<Synchronizer> same_vote_sync;
    ASSERT_OK(peer->RequestVoteImpl(
        &request,
        TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
        &response,
        &same_vote_sync));
    ASSERT_TRUE(response.vote_granted());
    ASSERT_FALSE(same_vote_sync.has_value());
  }

  // No extra flush should have been scheduled for another duplicate vote.
  ASSERT_EQ(flush_count_after_vote, flush_count());
}

// Verify that voting information is persisted to disk when
// RaftConsensus::Shutdown() is called with a cmeta flush still pending on a
// tombstoned/stopped replica.
//
// When a tombstoned replica processes RequestVote(), it schedules a cmeta
// flush on the serial cmeta_flush_pool_token_. If Shutdown() is called before
// that flush completes, Shutdown() must wait for all tasks on the pool token to
// drain (including the pending vote flush) so that the voting information is
// safely persisted to disk. This guarantees the Election Safety invariant even
// after an unexpected shutdown during tombstoned voting.
TEST_F(RaftConsensusQuorumTest, TombstonedVotePersistsOnShutdown) {
  constexpr int kNumReplicas = 3;
  ASSERT_OK(BuildAndStartConfig(kNumReplicas));

  // Replicate some messages so peers have a non-trivial last-logged OpId.
  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      5, 2, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds, &last_commit_sync));
  ASSERT_OK(last_commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 0, 2);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 1, 2);

  constexpr int kVoterIdx = 0;
  shared_ptr<RaftConsensus> peer;
  ASSERT_OK(peers_->GetPeerByIdx(kVoterIdx, &peer));

  // Stop the peer, simulating a tombstoned replica state: the cmeta flush pool
  // token stays active (it is shut down only in Shutdown()), which allows
  // tombstoned voting to continue working after Stop() is called.
  peer->Stop();

  const auto flush_count = [&]() {
    return peer->consensus_metadata_for_tests()->flush_count_for_tests();
  };
  const int64_t flush_count_before = flush_count();

  // Inject a blocking task onto the serial cmeta flush pool token to simulate
  // a pending flush. Because the token is serial, any task submitted after
  // this blocker (including the actual cmeta flush for the vote) will be
  // queued and run only after the blocker is released.
  CountDownLatch allow_blocker_to_finish(1);
  atomic<bool> blocker_has_run(false);
  ASSERT_OK(peer->cmeta_flush_pool_token_->Submit(
      [&allow_blocker_to_finish, &blocker_has_run]() {
        allow_blocker_to_finish.Wait();
        blocker_has_run = true;
      }
  ));

  // Prepare a vote request for the stopped/tombstoned peer. Peer 2 (the
  // current leader) is the candidate for the next Raft term.
  const auto next_term = last_op_id.term() + 1;
  VoteRequestPB request;
  request.set_tablet_id(kTestTablet);
  request.mutable_candidate_status()->mutable_last_received()->CopyFrom(last_op_id);
  request.set_candidate_uuid(fs_managers_[2]->uuid());
  request.set_candidate_term(next_term);
  request.set_ignore_live_leader(true);

  // Send the vote request to the tombstoned peer in a background thread.
  // The peer accepts the vote and schedules a cmeta flush (behind the blocker
  // on the serial pool token), then blocks in WaitForScheduledCmetaFlush()
  // until the flush completes.
  VoteResponsePB response;
  Status vote_status = Status::IllegalState("");
  atomic<bool> vote_request_completed(false);
  thread vote_thread([&] {
    vote_status = peer->RequestVote(
        &request,
        TabletVotingState(last_op_id, tablet::TABLET_DATA_TOMBSTONED),
        &response);
    vote_request_completed = true;
  });
  auto vote_thread_cleanup = MakeScopedCleanup([&]{
    allow_blocker_to_finish.CountDown();
    vote_thread.join();
  });

  // Wait until the vote request has been partially processed: the term advanced
  // and cmeta flush task scheduled on the cmeta flush pool token.
  // Because both the term advance and the flush scheduling happen under lock_,
  // observing CurrentTerm() >= next_term guarantees the flush was submitted.
  const auto deadline = MonoTime::Now() + MonoDelta::FromSeconds(60);
  while (peer->CurrentTerm() < next_term) {
    SleepFor(MonoDelta::FromMilliseconds(10));
    ASSERT_LT(MonoTime::Now(), deadline)
        << "timed out waiting for vote to be processed in-memory";
  }

  // The flush must not have happened yet: the blocker is still holding the
  // pool token and the vote's flush task is queued behind it.
  ASSERT_FALSE(blocker_has_run);
  ASSERT_FALSE(vote_request_completed);
  ASSERT_EQ(flush_count_before, flush_count());

  // Call Shutdown() while the cmeta flush for the vote is still pending.
  // Shutdown() internally calls Close() and Wait() on cmeta_flush_pool_token_,
  // awaiting for scheduled tasks' completion.
  thread release_thread([&allow_blocker_to_finish] {
    SleepFor(MonoDelta::FromMilliseconds(100));
    allow_blocker_to_finish.CountDown();
  });
  SCOPED_CLEANUP({ release_thread.join(); });

  peer->Shutdown();
  ASSERT_TRUE(blocker_has_run);

  // The vote request should have completed successfully since Shutdown()
  // waits for all the pending cmeta flush operations to complete.
  vote_thread_cleanup.run();
  ASSERT_OK(vote_status);
  ASSERT_TRUE(response.vote_granted());

  // Exactly one flush should have been scheduled and completed for the vote.
  ASSERT_EQ(flush_count_before + 1, flush_count());

  // The voting information must be persisted in the cmeta file on disk even
  // though Shutdown() was called with the flush still pending.
  NO_FATALS(AssertDurableTermAndVote(
      kVoterIdx, next_term, fs_managers_[2]->uuid()));
}

// Verify that voting information is persisted to disk when
// RaftConsensus::Shutdown() is called with a cmeta flush still pending.
//
// This is similar to the TombstonedVotePersistsOnShutdown scenario above,
// but there isn't intermediate RaftConsensus::Stop() call.
TEST_F(RaftConsensusQuorumTest, PendingVoteInfoPersistedOnShutdown) {
  constexpr int kNumReplicas = 3;
  ASSERT_OK(BuildAndStartConfig(kNumReplicas));

  // Replicate some messages so peers have a non-trivial last-logged OpId.
  OpId last_op_id;
  shared_ptr<Synchronizer> last_commit_sync;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      5, 2, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds, &last_commit_sync));
  ASSERT_OK(last_commit_sync->Wait());
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 0, 2);
  WaitForCommitIfNotAlreadyPresent(last_op_id.index(), 1, 2);

  constexpr int kVoterIdx = 0;
  shared_ptr<RaftConsensus> peer;
  ASSERT_OK(peers_->GetPeerByIdx(kVoterIdx, &peer));

  const auto flush_count = [&]() {
    return peer->consensus_metadata_for_tests()->flush_count_for_tests();
  };
  const int64_t flush_count_before = flush_count();

  // Inject a blocking task onto the serial cmeta flush pool token to simulate
  // a pending flush.
  CountDownLatch allow_blocker_to_finish(1);
  atomic<bool> blocker_has_run(false);
  ASSERT_OK(peer->cmeta_flush_pool_token_->Submit(
      [&allow_blocker_to_finish, &blocker_has_run]() {
        allow_blocker_to_finish.Wait();
        blocker_has_run = true;
      }
  ));

  // Prepare a vote request for the stopped/tombstoned peer. Peer 2 (the
  // current leader) is the candidate for the next Raft term.
  const auto next_term = last_op_id.term() + 1;
  VoteRequestPB request;
  request.set_tablet_id(kTestTablet);
  request.mutable_candidate_status()->mutable_last_received()->CopyFrom(last_op_id);
  request.set_candidate_uuid(fs_managers_[2]->uuid());
  request.set_candidate_term(next_term);
  request.set_ignore_live_leader(true);

  // Send the vote request to the tombstoned peer in a background thread.
  // The peer accepts the vote and schedules a cmeta flush (behind the blocker
  // on the serial pool token), then blocks in WaitForScheduledCmetaFlush()
  // until the flush completes.
  VoteResponsePB response;
  Status vote_status = Status::IllegalState("");
  atomic<bool> vote_request_completed(false);
  thread vote_thread([&] {
    vote_status = peer->RequestVote(
        &request,
        TabletVotingState(last_op_id, tablet::TABLET_DATA_TOMBSTONED),
        &response);
    vote_request_completed = true;
  });
  auto vote_thread_cleanup = MakeScopedCleanup([&]{
    allow_blocker_to_finish.CountDown();
    vote_thread.join();
  });

  // Wait until the vote request has been partially processed: the term advanced
  // and cmeta flush task scheduled on the cmeta flush pool token.
  // Because both the term advance and the flush scheduling happen under lock_,
  // observing CurrentTerm() >= next_term guarantees the flush was submitted.
  const auto deadline = MonoTime::Now() + MonoDelta::FromSeconds(60);
  while (peer->CurrentTerm() < next_term) {
    SleepFor(MonoDelta::FromMilliseconds(10));
    ASSERT_LT(MonoTime::Now(), deadline)
        << "timed out waiting for vote to be processed in-memory";
  }

  // The flush must not have happened yet: the blocker is still holding the
  // pool token and the vote's flush task is queued behind it.
  ASSERT_FALSE(vote_request_completed);
  ASSERT_FALSE(blocker_has_run);
  ASSERT_EQ(flush_count_before, flush_count());

  // Call Shutdown() while the cmeta flush for the vote is still pending.
  // Shutdown() internally calls Close() and Wait() on cmeta_flush_pool_token_,
  // awaiting for scheduled tasks' completion.
  thread release_thread([&allow_blocker_to_finish] {
    SleepFor(MonoDelta::FromMilliseconds(100));
    allow_blocker_to_finish.CountDown();
  });
  SCOPED_CLEANUP({ release_thread.join(); });

  peer->Shutdown();
  ASSERT_TRUE(blocker_has_run);

  // The vote request should have completed successfully, since Shutdown()
  // already waited for the flush to complete.
  vote_thread_cleanup.run();

  ASSERT_OK(vote_status);
  ASSERT_TRUE(response.vote_granted());

  // Exactly one flush should have been scheduled and completed for the vote.
  ASSERT_EQ(flush_count_before + 1, flush_count());

  // The voting information must be persisted in the cmeta file on disk even
  // though Shutdown() was called with the flush still pending.
  NO_FATALS(AssertDurableTermAndVote(
      kVoterIdx, next_term, fs_managers_[2]->uuid()));

  // Once shutdown, a peer doesn't accept vote requests.
  {
    VoteResponsePB response;
    const auto s = peer->RequestVote(
        &request,
        TabletVotingState(last_op_id, tablet::TABLET_DATA_TOMBSTONED),
        &response);
    ASSERT_TRUE(s.IsIllegalState()) << s.ToString();
    ASSERT_STR_CONTAINS(s.ToString(), "cannot vote while shut down");
  }
}

// Verify that a follower peer correctly flushes Raft consensus metadata
// exactly once per distinct new term encountered while processing
// UpdateConsensus() RPCs.
//
// This is a targeted regression test for the async cmeta-flushing introduced
// by [1]. With the async scheme, the cmeta snapshot is captured inside
// lock_ / update_lock_ and the actual I/O happens on a separate pool thread.
// This test scenario verifies that:
//   (a) each term advance in RaftConsensus::Update() schedules exactly
//       one cmeta flush
//   (b) repeated Update() calls within the same term do not trigger
//       additional flushes
//
// The companion integration test scenario FollowerCrashBeforeCmetaFlushRecovers
// in raft_consensus-itest.cc covers what happens when a crash occurs in the
// window between WAL sync and cmeta flush completion.
//
// [1] https://gerrit.cloudera.org/#/c/25160/
TEST_F(RaftConsensusQuorumTest, FollowerCmetaFlushedExactlyOncePerTermAdvance) {
  constexpr int kNumReplicas = 3;
  ASSERT_OK(BuildAndStartConfig(kNumReplicas));

  // Wait for the initial leader to replicate the configuration round.
  constexpr int kFollowerIdx = 0;
  constexpr int kLeaderIdx = 2;

  // Replicate a couple of messages so all peers have a non-trivial log.
  OpId last_op_id;
  vector<scoped_refptr<ConsensusRound>> rounds;
  NO_FATALS(ReplicateSequenceOfMessages(
      /*seq_size=*/3, kLeaderIdx, WAIT_FOR_ALL_REPLICAS, COMMIT_ONE_BY_ONE,
      &last_op_id, &rounds));

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> leader;
  ASSERT_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));

  const auto flush_count = [&]() {
    return follower->consensus_metadata_for_tests()->flush_count_for_tests();
  };

  // Baseline: record the flush count after all existing operations have been
  // processed. At this point the follower is at term T, the same as the the
  // leader's term.
  const int64_t flush_cnt_start = flush_count();

  // Send an update at a higher term (T +1) to trigger a term advance at the
  // follower. This should schedule exactly one cmeta flush.
  ConsensusRequestPB req;
  ConsensusResponsePB resp;
  req.set_tablet_id(kTestTablet);
  req.set_dest_uuid(follower->peer_uuid());
  req.set_caller_uuid(leader->peer_uuid());
  req.set_caller_term(last_op_id.term() + 1); // term (T + 1)
  req.mutable_preceding_id()->CopyFrom(last_op_id);
  req.set_committed_index(last_op_id.index());
  req.set_all_replicated_index(0);
  // last_idx_appended_to_leader equals preceding_id when no new ops are sent
  req.set_last_idx_appended_to_leader(last_op_id.index());

  ASSERT_OK(follower->Update(&req, &resp));
  // The follower should have accepted the heartbeat and advanced its term.
  ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
  ASSERT_EQ(last_op_id.term() + 1, resp.responder_term());

  // Exactly one flush should have been scheduled and completed for the term
  // advance T --> (T + 1).
  ASSERT_EQ(flush_cnt_start + 1, flush_count())
      << "expected exactly one cmeta flush on term advance";

  // Verify the on-disk (and in-memory) term matches the new term.
  {
    scoped_refptr<ConsensusMetadata> cmeta =
        ReadConsensusMetadataFromDisk(kFollowerIdx);
    ASSERT_EQ(last_op_id.term() + 1, cmeta->current_term())
        << "on-disk cmeta term must match the advanced term after flush";
  }

  // Send another Update() at the same term (T + 1). No new term advance,
  // so there should be no additional cmeta flush.
  resp.Clear();
  req.set_caller_term(last_op_id.term() + 1); // still term (T + 1)
  ASSERT_OK(follower->Update(&req, &resp));
  ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);

  ASSERT_EQ(flush_cnt_start + 1, flush_count())
      << "same-term Update() must not trigger an additional cmeta flush";

  // Advancing to term (T + 2): one more flush should occur.
  resp.Clear();
  req.set_caller_term(last_op_id.term() + 2);   // next term (T + 2)
  ASSERT_OK(follower->Update(&req, &resp));
  ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
  ASSERT_EQ(last_op_id.term() + 2, resp.responder_term());

  ASSERT_EQ(flush_cnt_start + 2, flush_count())
      << "expected exactly one additional cmeta flush on the next term advance";

  {
    scoped_refptr<ConsensusMetadata> cmeta =
        ReadConsensusMetadataFromDisk(kFollowerIdx);
    ASSERT_EQ(last_op_id.term() + 2, cmeta->current_term())
        << "on-disk cmeta term must match the last seen one after cmeta flush";
  }
}

// WAL fault hooks to emulate a slow fsync: once armed, the next calls
// to PostSync() block the WAL append thread until released.
class BlockingSyncLogHooks final : public log::LogFaultHooks {
 public:
  BlockingSyncLogHooks()
      : cond_(&lock_),
        num_armed_(0),
        num_blocked_(0),
        num_released_(0),
        release_all_(false) {
  }

  // Make the next 'num_syncs' calls to PostSync() block until released.
  void Arm(int num_syncs = 1) {
    std::lock_guard l(lock_);
    num_armed_ += num_syncs;
  }

  // Returns 'true' if the WAL append thread is blocked in PostSync(), waiting
  // for that to happen up to the specified timeout.
  bool WaitForSyncBlocked(const MonoDelta& timeout) {
    const auto deadline = MonoTime::Now() + timeout;
    std::lock_guard l(lock_);
    while (num_blocked_ <= num_released_) {
      if (!cond_.WaitUntil(deadline)) {
        return num_blocked_ > num_released_;
      }
    }
    return true;
  }

  // Unblock the earliest of the currently blocked calls to PostSync().
  void Release() {
    std::lock_guard l(lock_);
    CHECK_GT(num_blocked_, num_released_);
    ++num_released_;
    cond_.Broadcast();  // notify on num_released_ update
  }

  // Unblock all the blocked calls to PostSync() and make sure no further
  // calls to PostSync() block, regardless of prior calls to Arm().
  void ReleaseAll() {
    std::lock_guard l(lock_);
    release_all_ = true;
    cond_.Broadcast();  // notify on release_all_ change
  }

  Status PostSync() override {
    std::lock_guard l(lock_);
    if (release_all_ || num_armed_ == 0) {
      return Status::OK();
    }
    --num_armed_;
    const auto ticket = ++num_blocked_;
    cond_.Broadcast();  // notify on num_blocked_ update
    while (!release_all_ && num_released_ < ticket) {
      cond_.Wait();
    }
    return Status::OK();
  }

 private:
  Mutex lock_;
  ConditionVariable cond_;
  int num_armed_;
  int num_blocked_;
  int num_released_;
  bool release_all_;

  DISALLOW_COPY_AND_ASSIGN(BlockingSyncLogHooks);
};

// Run RaftConsensus::Update() for the specified request in a separate thread.
// If the thread hasn't been joined by Wait(), the destructor unblocks all
// the WAL syncs blocked by 'hooks' and joins the thread.
class AsyncUpdate final {
 public:
  AsyncUpdate(RaftConsensus* consensus,
              ConsensusRequestPB request,
              BlockingSyncLogHooks* hooks)
      : request_(std::move(request)),
        hooks_(hooks),
        done_(1),
        status_(Status::IllegalState("Update() hasn't completed")),
        thread_([this, consensus] {
          status_ = consensus->Update(&request_, &response_);
          done_.CountDown();
        }) {
  }

  ~AsyncUpdate() {
    if (thread_.joinable()) {
      hooks_->ReleaseAll();
      thread_.join();
    }
  }

  // Returns 'true' if Update() has completed within the specified timeout,
  // joining the thread in such case.
  bool Wait(const MonoDelta& timeout) {
    if (!done_.WaitFor(timeout)) {
      return false;
    }
    thread_.join();
    return true;
  }

  const Status& status() const { return status_; }
  const ConsensusResponsePB& response() const { return response_; }

 private:
  const ConsensusRequestPB request_;
  ConsensusResponsePB response_;
  BlockingSyncLogHooks* hooks_;
  CountDownLatch done_;
  Status status_;
  thread thread_;

  DISALLOW_COPY_AND_ASSIGN(AsyncUpdate);
};

// Verify that a follower doesn't report as received the ops which haven't yet
// been persisted in its WAL. The scenario is as follows:
//   1. Request A carries ops 10-20. These are appended to the follower's queue,
//      so the last appended OpId becomes 20, and 'update_lock_' is released
//      while A is waiting for a slow WAL fsync.
//   2. Request B arrives: the leader's RPC timed out and it retries with the
//      very same request. All of B's ops are deduplicated, so there is nothing
//      to append and nothing to wait for.
//   3. The 'last_received' field in B's response must be set to the OpId
//      already persisted in the WAL (i.e. 9), not to the OpId of the last op
//      appended to the queue (i.e. 20), because ops 10-20 aren't durable yet.
TEST_F(RaftConsensusQuorumTest, DuplicateUpdateWhileWalSyncPending) {
  constexpr int kNumReplicas = 3;
  constexpr int kFollowerIdx = 0;
  constexpr int kLeaderIdx = 2;
  constexpr int64_t kTerm = 1;
  constexpr int64_t kLastPersistedIdx = 9;
  constexpr int64_t kLastPendingIdx = 20;

  // No leader is elected: the requests to the follower are crafted below
  // as if they were sent by the leader at index 'kLeaderIdx'.
  ASSERT_OK(BuildConfig(kNumReplicas));

  // The hooks must be set before the WAL append thread becomes active.
  auto hooks = std::make_shared<BlockingSyncLogHooks>();
  logs_[kFollowerIdx]->SetLogFaultHooksForTests(hooks);
  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> leader;
  ASSERT_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));

  const auto make_request = [&](int64_t first_idx, int64_t last_idx) {
    return MakeUpdateRequest(
        follower, leader, kTerm,
        first_idx == 1 ? MinimumOpId() : MakeOpId(kTerm, first_idx - 1),
        kTerm, first_idx, last_idx);
  };

  // Have ops 1-9 persisted in the follower's WAL.
  {
    const auto req = make_request(1, kLastPersistedIdx);
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp.status().last_received());
  }

  // Send request A with ops 10-20, making the WAL fsync for those ops stall.
  hooks->Arm();
  const auto req = make_request(kLastPersistedIdx + 1, kLastPendingIdx);
  ConsensusResponsePB resp_a;
  Status status_a = Status::IllegalState("");
  thread thread_a([&] {
    status_a = follower->Update(&req, &resp_a);
  });
  auto thread_a_cleanup = MakeScopedCleanup([&] {
    hooks->ReleaseAll();
    thread_a.join();
  });

  ASSERT_TRUE(hooks->WaitForSyncBlocked(MonoDelta::FromSeconds(60)))
      << "timed out waiting for the WAL append thread to block in PostSync()";

  // Ops 10-20 have been appended, but they aren't persisted yet.
  const auto last_received = follower->GetLastOpId(RECEIVED_OPID);
  ASSERT_TRUE(last_received.has_value());
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), *last_received);

  // Request B, a retry of request A, arrives while A is still waiting
  // on the WAL fsync. It's run in a separate thread to fail the scenario
  // instead of hanging if the WAL sync were to block B as well.
  ConsensusResponsePB resp_b;
  Status status_b = Status::IllegalState("");
  CountDownLatch b_done(1);
  thread thread_b([&] {
    status_b = follower->Update(&req, &resp_b);
    b_done.CountDown();
  });
  auto thread_b_cleanup = MakeScopedCleanup([&] {
    hooks->ReleaseAll();
    thread_b.join();
  });
  ASSERT_TRUE(b_done.WaitFor(MonoDelta::FromSeconds(60)))
      << "request B is blocked while request A is waiting on WAL sync";
  thread_b_cleanup.cancel();
  thread_b.join();

  ASSERT_OK(status_b);
  ASSERT_FALSE(resp_b.status().has_error()) << SecureShortDebugString(resp_b);
  // Ops 10-20 are not yet durable, and the follower must not report them
  // as received.
  ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp_b.status().last_received())
      << SecureShortDebugString(resp_b);

  // Let request A complete: now all its ops are persisted.
  thread_a_cleanup.run();
  ASSERT_OK(status_a);
  ASSERT_FALSE(resp_a.status().has_error()) << SecureShortDebugString(resp_a);
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), resp_a.status().last_received());

  // Once ops 10-20 are persisted, a duplicate of request A reports them
  // as received.
  {
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), resp.status().last_received());
  }
}

// Verify when a follower populates ConsensusStatusPB::last_received_pending
// in its responses. It's should be done only when the response is sent over
// the fast path while there are operations appended to the queue
// but not persisted in the WAL yet.
//   1. Ops 1-9 are persisted: no 'last_received_pending' in the response.
//   2. Request A with ops 10-20 is stuck on WAL fsync. Request B
//      (a duplicate of A) gets a response with 'last_received' = 9 and
//      'last_received_pending' = 20.
//   3. Once A completes, neither its response nor the response to yet another
//      duplicate carries 'last_received_pending'.
TEST_F(RaftConsensusQuorumTest, LastReceivedPendingInResponse) {
  constexpr int kNumReplicas = 3;
  constexpr int kFollowerIdx = 0;
  constexpr int kLeaderIdx = 2;
  constexpr int64_t kTerm = 1;
  constexpr int64_t kLastPersistedIdx = 9;
  constexpr int64_t kLastPendingIdx = 20;

  ASSERT_OK(BuildConfig(kNumReplicas));

  auto hooks = std::make_shared<BlockingSyncLogHooks>();
  logs_[kFollowerIdx]->SetLogFaultHooksForTests(hooks);
  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> leader;
  ASSERT_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));

  const auto make_request = [&](int64_t first_idx, int64_t last_idx) {
    return MakeUpdateRequest(
        follower, leader, kTerm,
        first_idx == 1 ? MinimumOpId() : MakeOpId(kTerm, first_idx - 1),
        kTerm, first_idx, last_idx);
  };

  // Nothing is pending once ops 1-9 are persisted.
  {
    const auto req = make_request(1, kLastPersistedIdx);
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp.status().last_received());
    ASSERT_FALSE(resp.status().has_last_received_pending())
        << SecureShortDebugString(resp);

    // A duplicate request goes over the fast path, but still there is nothing
    // pending in the WAL.
    ConsensusResponsePB resp_dup;
    ASSERT_OK(follower->Update(&req, &resp_dup));
    ASSERT_FALSE(resp_dup.status().has_error()) << SecureShortDebugString(resp_dup);
    ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp_dup.status().last_received());
    ASSERT_FALSE(resp_dup.status().has_last_received_pending())
        << SecureShortDebugString(resp_dup);
  }

  // Send request A with ops 10-20, making the WAL fsync for those ops stall.
  hooks->Arm();
  const auto req = make_request(kLastPersistedIdx + 1, kLastPendingIdx);
  ConsensusResponsePB resp_a;
  Status status_a = Status::IllegalState("");
  thread thread_a([&] {
    status_a = follower->Update(&req, &resp_a);
  });
  auto thread_a_cleanup = MakeScopedCleanup([&] {
    hooks->ReleaseAll();
    thread_a.join();
  });
  ASSERT_TRUE(hooks->WaitForSyncBlocked(MonoDelta::FromSeconds(60)))
      << "timed out waiting for the WAL append thread to block in PostSync()";

  // Request B, a duplicate of A, must get the pending OpId in its response.
  ConsensusResponsePB resp_b;
  Status status_b = Status::IllegalState("");
  CountDownLatch b_done(1);
  thread thread_b([&] {
    status_b = follower->Update(&req, &resp_b);
    b_done.CountDown();
  });
  auto thread_b_cleanup = MakeScopedCleanup([&] {
    hooks->ReleaseAll();
    thread_b.join();
  });
  ASSERT_TRUE(b_done.WaitFor(MonoDelta::FromSeconds(60)))
      << "request B is blocked while request A is waiting on WAL sync";
  thread_b_cleanup.cancel();
  thread_b.join();

  ASSERT_OK(status_b);
  ASSERT_FALSE(resp_b.status().has_error()) << SecureShortDebugString(resp_b);
  ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp_b.status().last_received())
      << SecureShortDebugString(resp_b);
  ASSERT_TRUE(resp_b.status().has_last_received_pending())
      << SecureShortDebugString(resp_b);
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), resp_b.status().last_received_pending())
      << SecureShortDebugString(resp_b);

  // Let request A complete. Its response is not on the fast path, so there is
  // no pending OpId in it.
  thread_a_cleanup.run();
  ASSERT_OK(status_a);
  ASSERT_FALSE(resp_a.status().has_error()) << SecureShortDebugString(resp_a);
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), resp_a.status().last_received());
  ASSERT_FALSE(resp_a.status().has_last_received_pending())
      << SecureShortDebugString(resp_a);

  // Everything is persisted now: a duplicate gets no pending OpId.
  {
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), resp.status().last_received());
    ASSERT_FALSE(resp.status().has_last_received_pending())
        << SecureShortDebugString(resp);
  }
}

// Verify that a follower doesn't report as persisted the ops which have been
// truncated from its log while their WAL sync was pending. The scenario is:
//   1. Ops 1.1-1.9 are persisted in the follower's WAL.
//   2. Request A from the term-1 leader carries ops 1.10-1.20, and the WAL
//      sync for those stalls.
//   3. Request C from the term-2 leader carries ops 2.16-2.18 with preceding
//      OpId 1.15: the follower truncates its log after index 15, appends
//      ops 2.16-2.18, and the WAL sync for those stalls as well.
//   4. The WAL sync for A completes: ops 1.10-1.20 are now on disk, but
//      ops 1.16-1.20 are no longer in the log.
//   5. Request D, a retry of C, arrives while C is still waiting on the WAL
//      sync. All of D's ops are deduplicated, so there is nothing to wait for.
//      D's response must report neither 1.20 (truncated) nor 2.18 (not yet
//      persisted) as received, and it must not report any OpId as received
//      from the current leader.
TEST_F(RaftConsensusQuorumTest, TruncationWhileWalSyncPending) {
  constexpr int kNumReplicas = 3;
  constexpr int kFollowerIdx = 0;
  constexpr int kNewLeaderIdx = 1;
  constexpr int kOldLeaderIdx = 2;
  constexpr int64_t kOldTerm = 1;
  constexpr int64_t kNewTerm = 2;
  constexpr int64_t kLastPersistedIdx = 9;
  constexpr int64_t kTruncateAfterIdx = 15;
  constexpr int64_t kLastPendingIdx = 20;
  constexpr int64_t kNewLeaderLastIdx = 18;
  const auto kTimeout = MonoDelta::FromSeconds(60);

  // No leader is elected: the requests to the follower are crafted below
  // as if they were sent by the leaders at indexes 'kOldLeaderIdx'
  // and 'kNewLeaderIdx'.
  ASSERT_OK(BuildConfig(kNumReplicas));

  // The hooks must be set before the WAL append thread becomes active.
  auto hooks = std::make_shared<BlockingSyncLogHooks>();
  logs_[kFollowerIdx]->SetLogFaultHooksForTests(hooks);
  SCOPED_CLEANUP({
    hooks->ReleaseAll();
  });
  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> old_leader;
  ASSERT_OK(peers_->GetPeerByIdx(kOldLeaderIdx, &old_leader));
  shared_ptr<RaftConsensus> new_leader;
  ASSERT_OK(peers_->GetPeerByIdx(kNewLeaderIdx, &new_leader));

  // Have ops 1.1-1.9 persisted in the follower's WAL.
  {
    const auto req = MakeUpdateRequest(
        follower, old_leader, kOldTerm, MinimumOpId(),
        kOldTerm, 1, kLastPersistedIdx);
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kOldTerm, kLastPersistedIdx),
              resp.status().last_received());
  }

  // Make the WAL syncs for both request A and request C stall.
  hooks->Arm(2);
  AsyncUpdate update_a(
      follower.get(),
      MakeUpdateRequest(follower, old_leader, kOldTerm,
                        MakeOpId(kOldTerm, kLastPersistedIdx),
                        kOldTerm, kLastPersistedIdx + 1, kLastPendingIdx),
      hooks.get());
  ASSERT_TRUE(hooks->WaitForSyncBlocked(kTimeout))
      << "timed out waiting for the WAL sync for request A to block";

  const auto req_c = MakeUpdateRequest(
      follower, new_leader, kNewTerm, MakeOpId(kOldTerm, kTruncateAfterIdx),
      kNewTerm, kTruncateAfterIdx + 1, kNewLeaderLastIdx);
  AsyncUpdate update_c(follower.get(), req_c, hooks.get());
  // Wait for request C to truncate the log and append its ops.
  ASSERT_EVENTUALLY([&] {
    const auto last_received = follower->GetLastOpId(RECEIVED_OPID);
    ASSERT_TRUE(last_received.has_value());
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx), *last_received);
  });

  // A retry of request C while the WAL syncs for both A and C are pending:
  // only ops 1.1-1.9 are persisted at this point.
  {
    AsyncUpdate update_d(follower.get(), req_c, hooks.get());
    ASSERT_TRUE(update_d.Wait(kTimeout))
        << "request D is blocked while waiting on WAL sync";
    ASSERT_OK(update_d.status());
    const auto& resp = update_d.response();
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kOldTerm, kLastPersistedIdx),
              resp.status().last_received())
        << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kOldTerm, kLastPersistedIdx),
              resp.status().last_received_current_leader())
        << SecureShortDebugString(resp);
  }

  // Let the WAL sync for request A complete. The WAL append thread then runs
  // the completion callback for A's ops and blocks on the WAL sync for C's ops.
  hooks->Release();
  ASSERT_TRUE(hooks->WaitForSyncBlocked(kTimeout))
      << "timed out waiting for the WAL sync for request C to block";
  ASSERT_TRUE(update_a.Wait(kTimeout));
  ASSERT_OK(update_a.status());

  // Ops 1.16-1.20 are now on disk, but they have been truncated from the log,
  // while ops 2.16-2.18 aren't yet persisted. The OpId reported as received
  // must be in the part of the log that survived the truncation.
  {
    AsyncUpdate update_d(follower.get(), req_c, hooks.get());
    ASSERT_TRUE(update_d.Wait(kTimeout))
        << "request D is blocked while waiting on WAL sync";
    ASSERT_OK(update_d.status());
    const auto& resp = update_d.response();
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    const auto& last_received = resp.status().last_received();
    ASSERT_EQ(kOldTerm, last_received.term()) << SecureShortDebugString(resp);
    ASSERT_GE(last_received.index(), kLastPersistedIdx)
        << SecureShortDebugString(resp);
    ASSERT_LE(last_received.index(), kTruncateAfterIdx)
        << SecureShortDebugString(resp);
    ASSERT_EQ(last_received, resp.status().last_received_current_leader())
        << SecureShortDebugString(resp);
  }

  // Let the WAL sync for request C complete.
  hooks->Release();
  ASSERT_TRUE(update_c.Wait(kTimeout));
  ASSERT_OK(update_c.status());
  {
    const auto& resp = update_c.response();
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received());
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received_current_leader());
  }

  // Once ops 2.16-2.18 are persisted, a retry of request C reports them
  // as received.
  {
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req_c, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received());
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received_current_leader());
  }
}

// Verify that the follower accounts for the ops persisted in its WAL when
// a log truncation happens while the WAL sync for those ops is pending, but
// the ops themselves are not truncated. The scenario is:
//   1. Ops 1.1-1.9 are persisted in the follower's WAL.
//   2. Request A from the term-1 leader carries ops 1.10-1.15, and the WAL
//      sync for those stalls.
//   3. Request B from the term-1 leader carries ops 1.16-1.20, and those are
//      appended to the log while the WAL sync for A is still pending.
//   4. Request C from the term-2 leader carries ops 2.16-2.18 with preceding
//      OpId 1.15: the follower truncates its log after index 15 and appends
//      ops 2.16-2.18. The WAL sync for B's and C's ops stalls.
//   5. The WAL sync for A completes: ops 1.10-1.15 are now on disk, and they
//      have survived the truncation.
//   6. Request D, a retry of C, arrives while C is still waiting on the WAL
//      sync. D's response must report 1.15 as received.
TEST_F(RaftConsensusQuorumTest, PartialTruncationWhileWalSyncPending) {
  constexpr int kNumReplicas = 3;
  constexpr int kFollowerIdx = 0;
  constexpr int kNewLeaderIdx = 1;
  constexpr int kOldLeaderIdx = 2;
  constexpr int64_t kOldTerm = 1;
  constexpr int64_t kNewTerm = 2;
  constexpr int64_t kLastPersistedIdx = 9;
  constexpr int64_t kTruncateAfterIdx = 15;
  constexpr int64_t kLastPendingIdx = 20;
  constexpr int64_t kNewLeaderLastIdx = 18;
  const auto kTimeout = MonoDelta::FromSeconds(60);

  // No leader is elected: the requests to the follower are crafted below
  // as if they were sent by the leaders at indexes 'kOldLeaderIdx'
  // and 'kNewLeaderIdx'.
  ASSERT_OK(BuildConfig(kNumReplicas));

  // The hooks must be set before the WAL append thread becomes active.
  auto hooks = std::make_shared<BlockingSyncLogHooks>();
  logs_[kFollowerIdx]->SetLogFaultHooksForTests(hooks);
  SCOPED_CLEANUP({
    hooks->ReleaseAll();
  });
  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> old_leader;
  ASSERT_OK(peers_->GetPeerByIdx(kOldLeaderIdx, &old_leader));
  shared_ptr<RaftConsensus> new_leader;
  ASSERT_OK(peers_->GetPeerByIdx(kNewLeaderIdx, &new_leader));

  // Have ops 1.1-1.9 persisted in the follower's WAL.
  {
    const auto req = MakeUpdateRequest(
        follower, old_leader, kOldTerm, MinimumOpId(),
        kOldTerm, 1, kLastPersistedIdx);
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kOldTerm, kLastPersistedIdx),
              resp.status().last_received());
  }

  // Make the WAL sync for request A and the next WAL sync stall.
  hooks->Arm(2);
  AsyncUpdate update_a(
      follower.get(),
      MakeUpdateRequest(follower, old_leader, kOldTerm,
                        MakeOpId(kOldTerm, kLastPersistedIdx),
                        kOldTerm, kLastPersistedIdx + 1, kTruncateAfterIdx),
      hooks.get());
  ASSERT_TRUE(hooks->WaitForSyncBlocked(kTimeout))
      << "timed out waiting for the WAL sync for request A to block";

  AsyncUpdate update_b(
      follower.get(),
      MakeUpdateRequest(follower, old_leader, kOldTerm,
                        MakeOpId(kOldTerm, kTruncateAfterIdx),
                        kOldTerm, kTruncateAfterIdx + 1, kLastPendingIdx),
      hooks.get());
  ASSERT_EVENTUALLY([&] {
    const auto last_received = follower->GetLastOpId(RECEIVED_OPID);
    ASSERT_TRUE(last_received.has_value());
    ASSERT_EQ(MakeOpId(kOldTerm, kLastPendingIdx), *last_received);
  });

  const auto req_c = MakeUpdateRequest(
      follower, new_leader, kNewTerm, MakeOpId(kOldTerm, kTruncateAfterIdx),
      kNewTerm, kTruncateAfterIdx + 1, kNewLeaderLastIdx);
  AsyncUpdate update_c(follower.get(), req_c, hooks.get());
  ASSERT_EVENTUALLY([&] {
    const auto last_received = follower->GetLastOpId(RECEIVED_OPID);
    ASSERT_TRUE(last_received.has_value());
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx), *last_received);
  });

  // Let the WAL sync for request A complete. The WAL append thread then runs
  // the completion callback for A's ops and blocks on the WAL sync for
  // the ops of B and C.
  hooks->Release();
  ASSERT_TRUE(hooks->WaitForSyncBlocked(kTimeout))
      << "timed out waiting for the next WAL sync to block";
  ASSERT_TRUE(update_a.Wait(kTimeout));
  ASSERT_OK(update_a.status());

  // Ops 1.10-1.15 are persisted and survived the truncation, while ops
  // 1.16-1.20 are truncated and ops 2.16-2.18 aren't yet persisted.
  {
    AsyncUpdate update_d(follower.get(), req_c, hooks.get());
    ASSERT_TRUE(update_d.Wait(kTimeout))
        << "request D is blocked while waiting on WAL sync";
    ASSERT_OK(update_d.status());
    const auto& resp = update_d.response();
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kOldTerm, kTruncateAfterIdx),
              resp.status().last_received());
    ASSERT_EQ(MakeOpId(kOldTerm, kTruncateAfterIdx),
              resp.status().last_received_current_leader());
  }

  // Let the WAL sync for the ops of B and C complete.
  hooks->Release();
  ASSERT_TRUE(update_b.Wait(kTimeout));
  ASSERT_OK(update_b.status());
  ASSERT_TRUE(update_c.Wait(kTimeout));
  ASSERT_OK(update_c.status());
  {
    const auto& resp = update_c.response();
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received());
  }

  // Once ops 2.16-2.18 are persisted, a retry of request C reports them
  // as received.
  {
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req_c, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received());
    ASSERT_EQ(MakeOpId(kNewTerm, kNewLeaderLastIdx),
              resp.status().last_received_current_leader());
  }
}

// While flushing recently appended operations into the WAL and blocked on the
// file system I/O calls, RequestVote() must not wait on the WAL or hold
// update_lock_ across the sync. It should return promptly in both cases:
//   * with ignore_live_leader unset, the replica withholds votes after
//     accepting an Update() from the leader (LEADER_IS_ALIVE)
//   * with ignore_live_leader set, the replica compares against the last
//     appended OpId (1.10, not yet durable) and denies a candidate at 1.9
//     (LAST_OPID_TOO_OLD)
TEST_F(RaftConsensusQuorumTest, RequestVoteWhileWalSyncPending) {
  constexpr int kNumReplicas = 3;
  constexpr int kFollowerIdx = 0;
  constexpr int kLeaderIdx = 2;
  constexpr int64_t kTerm = 1;
  constexpr int64_t kLastPersistedIdx = 9;
  constexpr int64_t kLastPendingIdx = 10;
  constexpr int64_t kCandidateTerm = kTerm + 1;

  ASSERT_OK(BuildConfig(kNumReplicas));

  auto hooks = std::make_shared<BlockingSyncLogHooks>();
  logs_[kFollowerIdx]->SetLogFaultHooksForTests(hooks);
  ASSERT_OK(StartPeers());

  shared_ptr<RaftConsensus> follower;
  ASSERT_OK(peers_->GetPeerByIdx(kFollowerIdx, &follower));
  shared_ptr<RaftConsensus> leader;
  ASSERT_OK(peers_->GetPeerByIdx(kLeaderIdx, &leader));

  const auto make_request = [&](int64_t first_idx, int64_t last_idx) {
    return MakeUpdateRequest(
        follower, leader, kTerm,
        first_idx == 1 ? MinimumOpId() : MakeOpId(kTerm, first_idx - 1),
        kTerm, first_idx, last_idx);
  };

  // Have ops 1.1-1.9 persisted in the follower's WAL.
  {
    const auto req = make_request(1, kLastPersistedIdx);
    ConsensusResponsePB resp;
    ASSERT_OK(follower->Update(&req, &resp));
    ASSERT_FALSE(resp.status().has_error()) << SecureShortDebugString(resp);
    ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), resp.status().last_received());
  }

  // Append op 1.10 and block the WAL fsync.
  hooks->Arm();
  const auto req = make_request(kLastPendingIdx, kLastPendingIdx);
  ConsensusResponsePB update_resp;
  Status update_status = Status::IllegalState("");
  thread update_thread([&] {
    update_status = follower->Update(&req, &update_resp);
  });
  auto update_thread_cleanup = MakeScopedCleanup([&] {
    hooks->ReleaseAll();
    update_thread.join();
  });

  ASSERT_TRUE(hooks->WaitForSyncBlocked(MonoDelta::FromSeconds(60)))
      << "timed out waiting for the WAL append thread to block in PostSync()";

  const auto last_appended = follower->GetLastOpId(RECEIVED_OPID);
  ASSERT_TRUE(last_appended.has_value());
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), *last_appended);

  const auto last_persisted = follower->queue_->GetLastPersistedOpId();
  ASSERT_EQ(MakeOpId(kTerm, kLastPersistedIdx), last_persisted);

  const auto issue_request_vote = [&](bool ignore_live_leader,
                                      ConsensusErrorPB::Code expected_code) {
    VoteRequestPB vote_req;
    vote_req.set_tablet_id(kTestTablet);
    vote_req.set_candidate_uuid(leader->peer_uuid());
    vote_req.set_candidate_term(kCandidateTerm);
    vote_req.set_ignore_live_leader(ignore_live_leader);
    vote_req.mutable_candidate_status()->mutable_last_received()->CopyFrom(
        MakeOpId(kTerm, kLastPersistedIdx));

    VoteResponsePB vote_resp;
    Status vote_status = Status::IllegalState("");
    CountDownLatch vote_done(1);
    thread vote_thread([&] {
      vote_status = follower->RequestVote(
          &vote_req,
          TabletVotingState(nullopt, tablet::TABLET_DATA_READY),
          &vote_resp);
      vote_done.CountDown();
    });
    SCOPED_CLEANUP({
      vote_thread.join();
    });
    ASSERT_TRUE(vote_done.WaitFor(MonoDelta::FromSeconds(60)))
        << "RequestVote blocked while WAL sync is pending "
        << "(ignore_live_leader=" << ignore_live_leader << ")";

    ASSERT_OK(vote_status);
    ASSERT_FALSE(vote_resp.vote_granted());
    ASSERT_TRUE(vote_resp.has_consensus_error());
    ASSERT_EQ(expected_code, vote_resp.consensus_error().code());
    if (expected_code == ConsensusErrorPB::LAST_OPID_TOO_OLD) {
      ASSERT_EQ(kCandidateTerm, vote_resp.responder_term());
    }
  };

  NO_FATALS(issue_request_vote(/*ignore_live_leader=*/false,
                               ConsensusErrorPB::LEADER_IS_ALIVE));
  NO_FATALS(issue_request_vote(/*ignore_live_leader=*/true,
                               ConsensusErrorPB::LAST_OPID_TOO_OLD));

  update_thread_cleanup.run();
  ASSERT_OK(update_status);
  ASSERT_FALSE(update_resp.status().has_error())
      << SecureShortDebugString(update_resp);
  ASSERT_EQ(MakeOpId(kTerm, kLastPendingIdx), update_resp.status().last_received());
}

}  // namespace consensus
}  // namespace kudu
