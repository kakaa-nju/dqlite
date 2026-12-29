/*
 * Real-Raft DetSim oracle + UserState + abstract_state() plugin for
 * build-detsim-raft/dqlite-detsim-node-raft (unmodified upstream src/raft/).
 *
 * Offsets verified via `gdb ptype /o` on build-detsim-raft/dqlite-detsim-node-raft.
 */

#include "common.h"
#include "debug.h"
#include "guest.h"
#include "monitor.h"
#include "user_plugin.h"
#include "utils/expr_eval.hpp"

#include <sys/syscall.h>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

static constexpr uint64_t MIN_USER_ADDR = 0x400000ULL;
static constexpr uint64_t MAX_USER_ADDR = 0x0000800000000000ULL;
static constexpr int MAX_TRACKED_DBS = 64;
static constexpr int MAX_LOG_CHECK = 256;
static constexpr int SERVER_COUNT = 3;

/* Verified offsets from `gdb ptype /o` on dqlite-detsim-node-raft. */
static constexpr uint64_t OFF_NODE_REGISTRY          = 1544ULL;
static constexpr uint64_t OFF_NODE_RAFT              = 3384ULL;
static constexpr uint64_t OFF_RAFT_ID                = 32ULL;
static constexpr uint64_t OFF_RAFT_CURRENT_TERM      = 48ULL;
static constexpr uint64_t OFF_RAFT_VOTED_FOR         = 56ULL;
static constexpr uint64_t OFF_RAFT_LOG               = 64ULL;
static constexpr uint64_t OFF_RAFT_COMMIT_INDEX      = 136ULL;
static constexpr uint64_t OFF_RAFT_LAST_APPLIED      = 144ULL;
static constexpr uint64_t OFF_RAFT_LAST_STORED       = 152ULL;
static constexpr uint64_t OFF_RAFT_STATE             = 160ULL;
static constexpr uint64_t OFF_RAFT_LEADER_ID         = 176ULL;
static constexpr uint64_t OFF_RAFT_IN_PRE_VOTE       = 185ULL;
static constexpr uint64_t OFF_RAFT_SNAP_PENDING_IDX  = 264ULL;
static constexpr uint64_t OFF_RAFT_SNAP_PENDING_TERM = 272ULL;
static constexpr uint64_t OFF_RAFT_SNAP_PUT_DATA     = 320ULL;

static constexpr uint64_t OFF_LOG_ENTRIES            = 0ULL;
static constexpr uint64_t OFF_LOG_SIZE               = 8ULL;
static constexpr uint64_t OFF_LOG_FRONT              = 16ULL;
static constexpr uint64_t OFF_LOG_BACK               = 24ULL;
static constexpr uint64_t OFF_LOG_OFFSET             = 32ULL;
static constexpr uint64_t OFF_LOG_SNAP_LAST_INDEX    = 56ULL;

static constexpr uint64_t SIZEOF_RAFT_ENTRY          = 40ULL;
static constexpr uint64_t OFF_ENTRY_TERM             = 0ULL;
static constexpr uint64_t OFF_ENTRY_TYPE             = 8ULL;

static constexpr uint64_t OFF_REG_DBS                = 8ULL;
static constexpr uint64_t OFF_REG_SIZE               = 24ULL;
static constexpr uint64_t OFF_DB_COOKIE              = 24ULL;
static constexpr uint64_t OFF_DB_READ_INDEX          = 32ULL;
static constexpr uint64_t OFF_DB_ACTIVE_LEADER       = 48ULL;
static constexpr uint64_t OFF_DB_PENDING_QUEUE       = 56ULL;
static constexpr uint64_t OFF_DB_QUEUE               = 72ULL;

static constexpr uint16_t RAFT_STATE_UNAVAILABLE     = 0;
static constexpr uint16_t RAFT_STATE_FOLLOWER        = 1;
static constexpr uint16_t RAFT_STATE_LEADER          = 3;

struct oracle_shadow {
  uint64_t valid;
  uint64_t started;
  uint64_t current_term;
  uint64_t voted_for;
  uint64_t commit_index;
  uint64_t last_applied;
};

static oracle_shadow g_shadow[NP] = {};

struct log_entry_meta {
  uint64_t index;
  uint64_t term;
  uint16_t type;
};

struct server_view {
  bool ok;
  uint64_t node_addr;
  uint64_t raft_addr;
  uint64_t id;
  uint64_t current_term;
  uint64_t voted_for;
  uint64_t commit_index;
  uint64_t last_applied;
  uint64_t last_stored;
  uint64_t log_last_index;
  uint64_t log_offset;
  uint64_t log_snap_index;
  uint64_t log_entries_ptr;
  uint64_t log_size;
  uint64_t log_front;
  uint64_t log_back;
  uint64_t log_count;
  uint64_t known_leader_id;
  uint64_t snap_pending_idx;
  uint64_t snap_pending_term;
  uint64_t snap_put_data;
  uint16_t state;
  uint8_t in_pre_vote;
};

static bool plausible_ptr(uint64_t p) {
  return p >= MIN_USER_ADDR && p < MAX_USER_ADDR;
}

static bool plausible_aligned_ptr(uint64_t p) {
  return plausible_ptr(p) && (p & 7ULL) == 0;
}

static int bad(const char *name, const char *detail = nullptr) {
  if (detail != nullptr) {
    std::printf("[CHECK FAILED] %s: %s\n", name, detail);
  } else {
    std::printf("[CHECK FAILED] %s\n", name);
  }
  std::fflush(stdout);
  return 1;
}

static int server_count() {
  return NP >= 4 ? SERVER_COUNT : 1;
}

static bool safe_read(int pid, uint64_t addr, void *dst, int len) {
  if (pid <= 0 || !plausible_ptr(addr) || len <= 0) return false;
  tracee_read_mem(pid, reinterpret_cast<const void *>(addr), dst, len);
  return true;
}

template <typename T>
static bool safe_read_val(int pid, uint64_t addr, T &out) {
  return safe_read(pid, addr, &out, static_cast<int>(sizeof(T)));
}

static uint64_t env_u64(const char *name) {
  const char *s = std::getenv(name);
  if (s == nullptr || s[0] == '\0') return 0;
  return std::strtoull(s, nullptr, 0);
}

static uintptr_t cached_var(const char *name, uintptr_t &slot, bool &tried) {
  if (!tried) {
    tried = true;
    slot = get_var_addr(name);
  }
  return slot;
}

static bool read_server_view(int p, server_view &v) {
  v = server_view{};
  if (p < 0 || p >= NP) return false;
  int pid = ptmc_state.pids[p];
  if (pid <= 0) return false;

  static uintptr_t active_node_sym = 0;
  static bool active_node_tried = false;
  uintptr_t sym = cached_var("detsim_active_node", active_node_sym, active_node_tried);
  if (sym == 0) return false;

  uint64_t node = 0;
  if (!safe_read_val(pid, static_cast<uint64_t>(sym), node)) return false;
  if (!plausible_aligned_ptr(node)) return false;

  uint64_t raft = node + OFF_NODE_RAFT;
  uint8_t rbuf[328];
  if (!safe_read(pid, raft, rbuf, static_cast<int>(sizeof(rbuf)))) return false;

  auto u64_at = [&](uint64_t off) {
    uint64_t x = 0;
    std::memcpy(&x, rbuf + off, sizeof(x));
    return x;
  };
  auto u16_at = [&](uint64_t off) {
    uint16_t x = 0;
    std::memcpy(&x, rbuf + off, sizeof(x));
    return x;
  };

  auto u64_buf = [](const uint8_t *buf, uint64_t off) {
    uint64_t x = 0;
    std::memcpy(&x, buf + off, sizeof(x));
    return x;
  };
  v.node_addr = node;
  v.raft_addr = raft;
  v.id = u64_at(OFF_RAFT_ID);
  v.current_term = u64_at(OFF_RAFT_CURRENT_TERM);
  v.voted_for = u64_at(OFF_RAFT_VOTED_FOR);
  v.commit_index = u64_at(OFF_RAFT_COMMIT_INDEX);
  v.last_applied = u64_at(OFF_RAFT_LAST_APPLIED);
  v.last_stored = u64_at(OFF_RAFT_LAST_STORED);
  v.state = u16_at(OFF_RAFT_STATE);
  /* Offset 176 is follower_state.current_leader.id inside the state union. */
  v.known_leader_id = (v.state == 1) ? u64_at(OFF_RAFT_LEADER_ID) : 0;
  v.in_pre_vote = (v.state == 2) ? rbuf[OFF_RAFT_IN_PRE_VOTE] : 0;
  v.snap_pending_idx = u64_at(OFF_RAFT_SNAP_PENDING_IDX);
  v.snap_pending_term = u64_at(OFF_RAFT_SNAP_PENDING_TERM);
  v.snap_put_data = u64_at(OFF_RAFT_SNAP_PUT_DATA);

  if (v.state > RAFT_STATE_LEADER) return false;

  /* struct raft.log (offset 64) is a pointer to struct raft_log (72 bytes). */
  uint64_t log_ptr = u64_at(OFF_RAFT_LOG);
  if (log_ptr != 0) {
    if (!plausible_aligned_ptr(log_ptr)) return false;
    uint8_t lbuf[72];
    if (!safe_read(pid, log_ptr, lbuf, static_cast<int>(sizeof(lbuf)))) return false;
    v.log_entries_ptr = u64_buf(lbuf, OFF_LOG_ENTRIES);
    v.log_size = u64_buf(lbuf, OFF_LOG_SIZE);
    v.log_front = u64_buf(lbuf, OFF_LOG_FRONT);
    v.log_back = u64_buf(lbuf, OFF_LOG_BACK);
    v.log_offset = u64_buf(lbuf, OFF_LOG_OFFSET);
    v.log_snap_index = u64_buf(lbuf, OFF_LOG_SNAP_LAST_INDEX);
  }

  if (v.log_size > 1000000ULL) return false;
  if (v.log_size > 0 && (v.log_front >= v.log_size || v.log_back >= v.log_size)) return false;

  if (v.log_size == 0 || v.log_front == v.log_back) {
    v.log_count = 0;
  } else if (v.log_back > v.log_front) {
    v.log_count = v.log_back - v.log_front;
  } else {
    v.log_count = (v.log_size - v.log_front) + v.log_back;
  }
  v.log_last_index = v.log_offset + v.log_count;
  v.ok = true;
  return true;
}

static bool read_log_entry(int p, const server_view &v, uint64_t idx, log_entry_meta &out) {
  if (!v.ok || v.log_count == 0 || v.log_size == 0 || !plausible_aligned_ptr(v.log_entries_ptr)) {
    return false;
  }
  if (idx <= v.log_offset || idx > v.log_last_index) return false;
  uint64_t k = (idx - 1) - v.log_offset;
  if (k >= v.log_count) return false;
  uint64_t pos = (v.log_front + k) % v.log_size;
  uint64_t addr = v.log_entries_ptr + pos * SIZEOF_RAFT_ENTRY;
  uint8_t buf[16];
  if (!safe_read(ptmc_state.pids[p], addr, buf, static_cast<int>(sizeof(buf)))) return false;
  out.index = idx;
  std::memcpy(&out.term, buf + OFF_ENTRY_TERM, sizeof(out.term));
  std::memcpy(&out.type, buf + OFF_ENTRY_TYPE, sizeof(out.type));
  return true;
}

static int check_election_safety(const server_view views[], int ns) {
  for (int i = 0; i < ns; i++) {
    if (!views[i].ok || views[i].state != RAFT_STATE_LEADER) continue;
    for (int j = i + 1; j < ns; j++) {
      if (!views[j].ok || views[j].state != RAFT_STATE_LEADER) continue;
      if (views[i].current_term == views[j].current_term) {
        char msg[160];
        std::snprintf(msg, sizeof(msg), "two leaders p=%d(id=%llu) p=%d(id=%llu) in term=%llu",
                      i, (unsigned long long)views[i].id,
                      j, (unsigned long long)views[j].id,
                      (unsigned long long)views[i].current_term);
        return bad("election_safety", msg);
      }
    }
  }
  return 0;
}

static bool is_at_event_loop_idle(int p) {
  if (p < 0 || p >= NP) return false;
  const tracee_state &ts = ptmc_state.running_state.child[p];
  int nr = ts.si[0].nr;
  if (nr == SYS_epoll_pwait || nr == SYS_epoll_wait) return true;
  if (!ts.threads.empty() && ts.threads[0].pending_syscall.has_value()) {
    int pnr = ts.threads[0].pending_syscall->nr;
    if (pnr == SYS_epoll_pwait || pnr == SYS_epoll_wait) return true;
  }
  return false;
}

static int check_index_ordering(const server_view views[], int ns) {
  for (int p = 0; p < ns; p++) {
    const server_view &v = views[p];
    if (!v.ok || v.state == RAFT_STATE_UNAVAILABLE) continue;
    /* Note: during an in-flight append on the leader, log_last_index can be
     * ahead of last_stored, and last_stored >= commit_index >= last_applied.
     * Wait: after snapshot restore, last_stored >= snapshot.last_index. */
    if (v.last_applied > v.commit_index ||
        v.commit_index > v.last_stored ||
        v.last_stored > v.log_last_index) {
      /* Allow transient states mid-syscall (e.g. tracef inside logRestore() ->
       * removeSuffix()) or while a snapshot take or put is in flight. */
      if (v.snap_pending_term != 0 || v.snap_put_data != 0 ||
          !is_at_event_loop_idle(p)) {
        continue;
      }
      if (v.log_last_index < v.log_snap_index) continue;
      char msg[256];
      std::snprintf(msg, sizeof(msg),
                    "p=%d state=%u term=%llu applied=%llu commit=%llu stored=%llu log_snap=%llu log_last=%llu",
                    p, (unsigned)v.state,
                    (unsigned long long)v.current_term,
                    (unsigned long long)v.last_applied,
                    (unsigned long long)v.commit_index,
                    (unsigned long long)v.last_stored,
                    (unsigned long long)v.log_snap_index,
                    (unsigned long long)v.log_last_index);
      return bad("index_ordering", msg);
    }
  }
  return 0;
}

static int check_committed_log_agreement(const server_view views[], int ns) {
  for (int i = 0; i < ns; i++) {
    const server_view &a = views[i];
    if (!a.ok || a.state == RAFT_STATE_UNAVAILABLE || a.log_count == 0) continue;
    for (int j = i + 1; j < ns; j++) {
      const server_view &b = views[j];
      if (!b.ok || b.state == RAFT_STATE_UNAVAILABLE || b.log_count == 0) continue;
      uint64_t start = (a.log_offset > b.log_offset ? a.log_offset : b.log_offset) + 1;
      uint64_t min_commit = a.commit_index < b.commit_index ? a.commit_index : b.commit_index;
      if (min_commit < start) continue;
      if (min_commit - start > MAX_LOG_CHECK) {
        start = min_commit - MAX_LOG_CHECK;
      }
      for (uint64_t idx = start; idx <= min_commit; idx++) {
        log_entry_meta ea{}, eb{};
        if (!read_log_entry(i, a, idx, ea) || !read_log_entry(j, b, idx, eb)) continue;
        if (ea.term != eb.term || ea.type != eb.type) {
          char msg[192];
          std::snprintf(msg, sizeof(msg),
                        "idx=%llu p=%d(t=%llu,ty=%u) != p=%d(t=%llu,ty=%u)",
                        (unsigned long long)idx,
                        i, (unsigned long long)ea.term, (unsigned)ea.type,
                        j, (unsigned long long)eb.term, (unsigned)eb.type);
          return bad("committed_log_agreement", msg);
        }
      }
    }
  }
  return 0;
}

static int check_monotonic_and_update_shadow(const server_view views[], int ns) {
  for (int p = 0; p < ns; p++) {
    const server_view &v = views[p];
    oracle_shadow &s = g_shadow[p];
    if (!v.ok || v.state == RAFT_STATE_UNAVAILABLE) {
      /* Node is restarting or not yet started: keep term/vote shadow across
       * restarts, reset started so commit_index re-baselines after recovery. */
      s.started = 0;
      continue;
    }
    if (s.valid) {
      if (v.current_term < s.current_term) {
        char msg[128];
        std::snprintf(msg, sizeof(msg), "p=%d term %llu -> %llu",
                      p, (unsigned long long)s.current_term, (unsigned long long)v.current_term);
        return bad("term_monotonic", msg);
      }
      if (v.current_term == s.current_term && s.voted_for != 0 &&
          v.voted_for != s.voted_for) {
        char msg[160];
        std::snprintf(msg, sizeof(msg), "p=%d term=%llu vote %llu -> %llu",
                      p, (unsigned long long)v.current_term,
                      (unsigned long long)s.voted_for, (unsigned long long)v.voted_for);
        return bad("vote_monotonic", msg);
      }
      if (s.started && v.commit_index < s.commit_index) {
        char msg[128];
        std::snprintf(msg, sizeof(msg), "p=%d commit %llu -> %llu",
                      p, (unsigned long long)s.commit_index, (unsigned long long)v.commit_index);
        return bad("commit_monotonic", msg);
      }
    }
    s.valid = 1;
    s.started = 1;
    s.current_term = v.current_term;
    s.voted_for = v.voted_for;
    s.commit_index = v.commit_index;
    s.last_applied = v.last_applied;
  }
  return 0;
}

static int check_snapshot_wipe_after_failure(const server_view views[], int ns) {
  for (int p = 0; p < ns; p++) {
    const server_view &v = views[p];
    if (!v.ok || v.state == RAFT_STATE_UNAVAILABLE) continue;
    if (!(v.log_snap_index > 0 && v.last_stored < v.log_snap_index)) continue;
    if (v.snap_pending_term != 0 || v.snap_put_data != 0 ||
        !is_at_event_loop_idle(p)) {
      continue;
    }
    char msg[224];
    std::snprintf(msg, sizeof(msg),
                  "p=%d state=%u term=%llu commit=%llu applied=%llu stored=%llu log_snap=%llu log_last=%llu",
                  p, (unsigned)v.state,
                  (unsigned long long)v.current_term,
                  (unsigned long long)v.commit_index,
                  (unsigned long long)v.last_applied,
                  (unsigned long long)v.last_stored,
                  (unsigned long long)v.log_snap_index,
                  (unsigned long long)v.log_last_index);
    return bad("snapshot_put_log_wipe", msg);
  }
  return 0;
}

static uint32_t read_le32(const uint8_t *b) {
  return static_cast<uint32_t>(b[0]) |
         (static_cast<uint32_t>(b[1]) << 8) |
         (static_cast<uint32_t>(b[2]) << 16) |
         (static_cast<uint32_t>(b[3]) << 24);
}

static uint64_t read_le64(const uint8_t *b) {
  uint64_t v = 0;
  for (unsigned i = 0; i < 8; i++) {
    v |= static_cast<uint64_t>(b[i]) << (8u * i);
  }
  return v;
}

static bool read_vfs_raft_meta(int p, uint64_t &disk_term, uint64_t &disk_vote) {
  static constexpr uint32_t kMetaMagic = 0x524D4554u; /* "RMET" */
  static constexpr uint32_t kFormatVer = 1u;
  static constexpr size_t kMetaSize = 28u;
  const auto &fs = ptmc_state.fs_states[p].filesystem;
  for (const auto &entry : fs) {
    const std::string &path = entry.first;
    if (path.size() < 10 || path.compare(path.size() - 10, 10, "/raft_meta") != 0) {
      continue;
    }
    const auto &content = entry.second.content;
    if (content.size() < kMetaSize) continue;
    const uint8_t *b = reinterpret_cast<const uint8_t *>(content.data());
    if (read_le32(b) != kMetaMagic || read_le32(b + 4) != kFormatVer) continue;
    disk_term = read_le64(b + 8);
    disk_vote = read_le64(b + 16);
    return true;
  }
  return false;
}

static int check_durable_meta_equivalence(const server_view views[], int ns) {
  for (int p = 0; p < ns; p++) {
    const server_view &v = views[p];
    if (!v.ok || v.current_term == 0) continue;
    /* Guard on RAFT_STATE_UNAVAILABLE or event-loop idle (epoll_pwait /
     * epoll_wait) so we never observe the healthy sync_dir() window between
     * rename("raft_meta.tmp", "raft_meta") and updating r->current_term /
     * r->voted_for inside persist_meta() callers. */
    bool quiescent = (v.state == RAFT_STATE_UNAVAILABLE) ||
                     is_at_event_loop_idle(p);
    if (!quiescent) continue;
    uint64_t disk_term = 0;
    uint64_t disk_vote = 0;
    if (!read_vfs_raft_meta(p, disk_term, disk_vote)) continue;
    if (v.current_term != disk_term || v.voted_for != disk_vote) {
      char msg[224];
      std::snprintf(msg, sizeof(msg),
                    "p=%d mem=(term=%llu,vote=%llu) disk=(term=%llu,vote=%llu) (state=%u in_pre_vote=%u)",
                    p,
                    (unsigned long long)v.current_term,
                    (unsigned long long)v.voted_for,
                    (unsigned long long)disk_term,
                    (unsigned long long)disk_vote,
                    (unsigned)v.state,
                    (unsigned)v.in_pre_vote);
      return bad("durable_meta_desync", msg);
    }
  }
  return 0;
}

static int check_dqlite_witnesses(int ns) {
  static const char *kWitnesses[] = {
      "detsim_oracle_null_type_error",
      "detsim_oracle_failed_exec_txn_write",
      "detsim_oracle_query_partial_error",
      "detsim_oracle_wal_out_of_order_write",
      "detsim_oracle_fsm_apply_error",
      "detsim_oracle_follower_apply_uncommitted",
      "detsim_oracle_raft_append_gap",
      "detsim_oracle_raft_term_regression",
      "detsim_oracle_duplicate_apply",
      "detsim_oracle_raft_log_conflict",
      "detsim_oracle_raft_leader_conflict",
  };
  static uintptr_t addrs[sizeof(kWitnesses) / sizeof(kWitnesses[0])] = {};
  static bool resolved = false;
  if (!resolved) {
    resolved = true;
    for (size_t i = 0; i < sizeof(kWitnesses) / sizeof(kWitnesses[0]); i++) {
      addrs[i] = get_var_addr(kWitnesses[i]);
    }
  }
  for (int p = 0; p < ns; p++) {
    int pid = ptmc_state.pids[p];
    if (pid <= 0) continue;
    for (size_t i = 0; i < sizeof(kWitnesses) / sizeof(kWitnesses[0]); i++) {
      if (addrs[i] == 0) continue;
      long val = 0;
      if (safe_read_val(pid, static_cast<uint64_t>(addrs[i]), val) && val != 0) {
        return bad(kWitnesses[i]);
      }
    }
  }

  /* Check client sticky violation witness on nodes ns..NP-1. */
  uint64_t viol_addr = env_u64("DQLITE_CLIENT_VIOLATION_ADDR");
  if (viol_addr != 0) {
    for (int p = ns; p < NP; p++) {
      int pid = ptmc_state.pids[p];
      if (pid <= 0) continue;
      long viol = 0;
      if (safe_read_val(pid, viol_addr, viol) && viol != 0) {
        char msg[64];
        std::snprintf(msg, sizeof(msg), "client p=%d violation=%ld", p, viol);
        return bad("client_durability_violation", msg);
      }
    }
  }
  return 0;
}

static int check_db_registry(const server_view views[], int ns) {
  for (int p = 0; p < ns; p++) {
    const server_view &v = views[p];
    if (!v.ok || v.state == RAFT_STATE_UNAVAILABLE) continue;
    int pid = ptmc_state.pids[p];
    uint64_t reg = v.node_addr + OFF_NODE_REGISTRY;
    uint64_t reg_size = 0;
    uint64_t head_addr = reg + OFF_REG_DBS;
    uint64_t cur = 0;
    if (!safe_read_val(pid, reg + OFF_REG_SIZE, reg_size)) continue;
    if (!safe_read_val(pid, head_addr, cur)) continue;
    if (reg_size > MAX_TRACKED_DBS) continue;

    uint64_t count = 0;
    while (cur != head_addr && count < MAX_TRACKED_DBS) {
      if (!plausible_aligned_ptr(cur)) break;
      uint64_t db_addr = cur - OFF_DB_QUEUE;
      uint64_t active_leader = 0, pnext = 0, pprev = 0, next = 0;
      if (!safe_read_val(pid, db_addr + OFF_DB_ACTIVE_LEADER, active_leader)) break;
      if (!safe_read_val(pid, db_addr + OFF_DB_PENDING_QUEUE, pnext)) break;
      if (!safe_read_val(pid, db_addr + OFF_DB_PENDING_QUEUE + 8, pprev)) break;
      if (!safe_read_val(pid, db_addr + OFF_DB_QUEUE, next)) break;
      uint64_t phead = db_addr + OFF_DB_PENDING_QUEUE;
      bool pending_empty = (pnext == phead && pprev == phead);
      if (active_leader == 0 && !pending_empty) {
        return bad("db_pending_without_active_leader");
      }
      count++;
      cur = next;
    }
    if (cur == head_addr && count != reg_size) {
      return bad("db_registry_size_mismatch");
    }
  }
  return 0;
}

static uint64_t mix64(uint64_t h, uint64_t x) {
  h ^= x + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  h ^= h >> 31;
  return h;
}

extern "C" {

int user_state_size(int idx) {
  if (idx < 0 || idx >= NP) return 0;
  return static_cast<int>(sizeof(oracle_shadow));
}

void user_state_save(int idx, void *dst) {
  if (idx < 0 || idx >= NP || dst == nullptr) return;
  std::memcpy(dst, &g_shadow[idx], sizeof(g_shadow[idx]));
}

void user_state_load(int idx, const void *src, int size) {
  if (idx < 0 || idx >= NP || src == nullptr) return;
  if (size != static_cast<int>(sizeof(oracle_shadow))) return;
  std::memcpy(&g_shadow[idx], src, sizeof(g_shadow[idx]));
}

int check(void) {
  int ns = server_count();
  server_view views[NP];
  for (int p = 0; p < ns; p++) {
    (void)read_server_view(p, views[p]);
  }
  int rc = 0;
  rc |= check_election_safety(views, ns);
  rc |= check_index_ordering(views, ns);
  rc |= check_snapshot_wipe_after_failure(views, ns);
  rc |= check_committed_log_agreement(views, ns);
  rc |= check_monotonic_and_update_shadow(views, ns);
  rc |= check_durable_meta_equivalence(views, ns);
  rc |= check_dqlite_witnesses(ns);
  rc |= check_db_registry(views, ns);
  return rc;
}

uint64_t abstract_state(void) {
  int ns = server_count();
  uint64_t h = 0x5241465441425354ULL;
  for (int p = 0; p < ns; p++) {
    server_view v;
    if (!read_server_view(p, v)) {
      h = mix64(h, 0xff00ULL | static_cast<uint64_t>(p));
      continue;
    }
    uint64_t packed = 0;
    packed |= (static_cast<uint64_t>(v.state) & 0x3ULL);
    packed |= ((v.current_term < 15ULL ? v.current_term : 15ULL) << 2);
    packed |= ((v.commit_index < 15ULL ? v.commit_index : 15ULL) << 6);
    packed |= ((v.last_applied < 15ULL ? v.last_applied : 15ULL) << 10);
    packed |= ((v.known_leader_id & 0x3ULL) << 14);
    packed |= ((v.snap_pending_term != 0 ? 1ULL : 0ULL) << 16);
    packed |= ((v.voted_for & 0x3ULL) << 17);
    h = mix64(h, packed ^ (static_cast<uint64_t>(p) << 32));
  }
  uint64_t acked_addr = env_u64("DQLITE_CLIENT_ACKED_ADDR");
  if (acked_addr != 0) {
    for (int p = ns; p < NP; p++) {
      int pid = ptmc_state.pids[p];
      if (pid <= 0) continue;
      long acked = 0;
      if (safe_read_val(pid, acked_addr, acked)) {
        h = mix64(h, static_cast<uint64_t>(acked) ^ (static_cast<uint64_t>(p) << 40));
      }
    }
  }
  return h;
}

} // extern "C"
