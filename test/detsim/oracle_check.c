#include "common.h"
#include "guest.h"
#include "debug.h"
#include "user_plugin.h"
#include "utils/expr_eval.hpp"
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>

static constexpr int MAX_TRACKED_DBS = 128;
static const uint64_t MIN_USER_ADDR = 0x400000ULL;
static const uint64_t MAX_USER_ADDR = 0x0000800000000000ULL;
static const uint64_t DQLITE_NODE_REGISTRY_OFFSET = 1544ULL;
static const uint64_t REGISTRY_DBS_OFFSET = 8ULL;
static const uint64_t DB_QUEUE_OFFSET = 72ULL;
static const uint64_t DB_PENDING_QUEUE_OFFSET = 56ULL;
static const long RAFT_LEADER_STATE = 3;

struct check_shadow_state {
  long valid;
  long term;
  long commit_index;
  long last_applied;
  long n_dbs;
  long db_addr[MAX_TRACKED_DBS];
  long db_cookie[MAX_TRACKED_DBS];
  long db_read_index[MAX_TRACKED_DBS];
};

static check_shadow_state g_shadow[NP] = {};

struct db_view {
  uint64_t addr;
  uint64_t cookie;
  uint64_t read_index;
  uint64_t active_leader;
  uint64_t pending_next;
  uint64_t pending_prev;
};

struct node_view {
  uint64_t mock_addr;
  uint64_t raft_addr;
  uint64_t node_addr;
  uint64_t registry_addr;
  bool idle_initialized;
  bool idle_running;
  bool started;
  uint64_t jobs_head;
  uint64_t jobs_tail;
  uint64_t last_index;
  uint64_t current_term;
  uint64_t commit_index;
  uint64_t last_applied;
  uint64_t last_stored;
  long raft_state;
  long config_n;
  uint64_t registry_size;
  int n_dbs;
  db_view dbs[MAX_TRACKED_DBS];
};

static bool plausible_uptr(uint64_t p) {
  return p >= MIN_USER_ADDR && p < MAX_USER_ADDR && (p & 7ULL) == 0;
}

static int bad(const char *name) {
  std::printf("[CHECK FAILED] %s", name);
  return 1;
}

static int server_count() { return NP >= 4 ? 3 : 1; }

static bool read_long_expr(const std::string &expr, long &out, int proc) {
  bool ok = false;
  long value = eval<long>(expr, proc, &ok);
  if (!ok) return false;
  out = value;
  return true;
}

static bool read_u64_expr(const std::string &expr, uint64_t &out, int proc) {
  bool ok = false;
  uint64_t value = eval<uint64_t>(expr, proc, &ok);
  if (!ok) return false;
  out = value;
  return true;
}

static bool read_bool_expr(const std::string &expr, bool &out, int proc) {
  bool ok = false;
  bool value = eval<bool>(expr, proc, &ok);
  if (!ok) return false;
  out = value;
  return true;
}

static std::string addr_expr(const char *fmt, uint64_t addr) {
  char buf[256];
  std::snprintf(buf, sizeof(buf), fmt, static_cast<unsigned long long>(addr));
  return std::string(buf);
}

static bool load_node_view(node_view &v, int proc) {
  v = node_view{};
  uintptr_t mock_sym = get_var_addr("mock");
  if (mock_sym == 0) return false;
  uint64_t m = static_cast<uint64_t>(mock_sym);
  v.mock_addr = m;

  if (!read_bool_expr(addr_expr("((mock_raft_state *)0x%llx)->idle_initialized", m), v.idle_initialized, proc)) return false;
  if (!read_bool_expr(addr_expr("((mock_raft_state *)0x%llx)->idle_running", m), v.idle_running, proc)) return false;
  if (!read_bool_expr(addr_expr("((mock_raft_state *)0x%llx)->started", m), v.started, proc)) return false;
  if (!read_u64_expr(addr_expr("((mock_raft_state *)0x%llx)->jobs_head", m), v.jobs_head, proc)) return false;
  if (!read_u64_expr(addr_expr("((mock_raft_state *)0x%llx)->jobs_tail", m), v.jobs_tail, proc)) return false;
  if (!read_u64_expr(addr_expr("((mock_raft_state *)0x%llx)->last_index", m), v.last_index, proc)) return false;

  uint64_t owner = 0;
  if (!read_u64_expr(addr_expr("((mock_raft_state *)0x%llx)->owner", m), owner, proc)) return false;
  if (!plausible_uptr(owner)) return false;
  v.raft_addr = owner;

  if (!read_u64_expr(addr_expr("((raft *)0x%llx)->current_term", owner), v.current_term, proc)) return false;
  if (!read_u64_expr(addr_expr("((raft *)0x%llx)->commit_index", owner), v.commit_index, proc)) return false;
  if (!read_u64_expr(addr_expr("((raft *)0x%llx)->last_applied", owner), v.last_applied, proc)) return false;
  if (!read_u64_expr(addr_expr("((raft *)0x%llx)->last_stored", owner), v.last_stored, proc)) return false;
  if (!read_long_expr(addr_expr("((raft *)0x%llx)->state", owner), v.raft_state, proc)) return false;
  if (!read_long_expr(addr_expr("((raft *)0x%llx)->configuration.n", owner), v.config_n, proc)) return false;

  uint64_t node = 0;
  if (!read_u64_expr(addr_expr("((raft *)0x%llx)->data", owner), node, proc)) return false;
  if (!plausible_uptr(node)) return false;
  v.node_addr = node;

  uint64_t reg = node + DQLITE_NODE_REGISTRY_OFFSET;
  if (!plausible_uptr(reg)) return false;
  v.registry_addr = reg;

  if (!read_u64_expr(addr_expr("((registry *)0x%llx)->size", reg), v.registry_size, proc)) return false;

  uint64_t first = 0;
  if (!read_u64_expr(addr_expr("((registry *)0x%llx)->dbs.next", reg), first, proc)) return false;
  uint64_t head_addr = reg + REGISTRY_DBS_OFFSET;
  uint64_t cur = first;
  int count = 0;

  while (cur != head_addr) {
    if (!plausible_uptr(cur)) return false;
    if (count >= MAX_TRACKED_DBS) return false;
    uint64_t db_addr = cur - DB_QUEUE_OFFSET;
    if (!plausible_uptr(db_addr)) return false;
    db_view &d = v.dbs[count];
    d.addr = db_addr;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->cookie", db_addr), d.cookie, proc)) return false;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->read_index", db_addr), d.read_index, proc)) return false;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->active_leader", db_addr), d.active_leader, proc)) return false;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->pending_queue.next", db_addr), d.pending_next, proc)) return false;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->pending_queue.prev", db_addr), d.pending_prev, proc)) return false;
    uint64_t next = 0;
    if (!read_u64_expr(addr_expr("((db *)0x%llx)->queue.next", db_addr), next, proc)) return false;
    count++;
    cur = next;
  }
  v.n_dbs = count;
  return true;
}

static void update_shadow(int proc) {
  node_view v;
  if (!load_node_view(v, proc)) return;
  check_shadow_state &s = g_shadow[proc];
  long old_term = s.term;
  bool was_valid = s.valid != 0;
  long term = static_cast<long>(v.current_term);
  bool new_term = !was_valid || old_term != term;
  bool quiescent = (v.jobs_head == 0 && v.jobs_tail == 0);

  s.valid = 1;
  s.term = term;
  s.commit_index = static_cast<long>(v.commit_index);
  s.last_applied = static_cast<long>(v.last_applied);

  if (new_term) {
    s.n_dbs = 0;
    for (int i = 0; i < MAX_TRACKED_DBS; i++) {
      s.db_addr[i] = 0;
      s.db_cookie[i] = 0;
      s.db_read_index[i] = 0;
    }
  }
  if (quiescent) {
    int n = v.n_dbs;
    if (n < 0) n = 0;
    if (n > MAX_TRACKED_DBS) n = MAX_TRACKED_DBS;
    s.n_dbs = n;
    for (int i = 0; i < n; i++) {
      s.db_addr[i] = static_cast<long>(v.dbs[i].addr);
      s.db_cookie[i] = static_cast<long>(v.dbs[i].cookie);
      s.db_read_index[i] = static_cast<long>(v.dbs[i].read_index);
    }
    for (int i = n; i < MAX_TRACKED_DBS; i++) {
      s.db_addr[i] = 0;
      s.db_cookie[i] = 0;
      s.db_read_index[i] = 0;
    }
  }
}

extern "C" {
  int user_state_size(int idx) {
    if (idx < 0 || idx >= NP) return 0;
    return static_cast<int>(sizeof(check_shadow_state));
  }

  void user_state_save(int idx, void *dst) {
    if (idx < 0 || idx >= NP || dst == nullptr) return;
    std::memcpy(dst, &g_shadow[idx], sizeof(g_shadow[idx]));
  }

  void user_state_load(int idx, const void *src, int size) {
    if (idx < 0 || idx >= NP || src == nullptr) return;
    if (size != static_cast<int>(sizeof(check_shadow_state))) return;
    std::memcpy(&g_shadow[idx], src, sizeof(g_shadow[idx]));
  }

  int check_raft_index_ordering() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (!v.started) continue;
      if (!(v.last_applied <= v.commit_index && v.commit_index <= v.last_stored && v.last_stored <= v.last_index))
        return bad("raft_index_ordering");
    }
    return 0;
  }

  int check_term_monotonic() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (!g_shadow[p].valid) continue;
      if (v.current_term < static_cast<uint64_t>(g_shadow[p].term)) return bad("term_monotonic");
    }
    return 0;
  }

  int check_commit_index_monotonic() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (!g_shadow[p].valid) continue;
      if (v.commit_index < static_cast<uint64_t>(g_shadow[p].commit_index)) return bad("commit_index_monotonic");
    }
    return 0;
  }

  int check_last_applied_monotonic() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (!g_shadow[p].valid) continue;
      if (v.last_applied < static_cast<uint64_t>(g_shadow[p].last_applied)) return bad("last_applied_monotonic");
    }
    return 0;
  }

  int check_read_index_within_log() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (v.jobs_head != 0 || v.jobs_tail != 0) continue;
      for (int i = 0; i < v.n_dbs; i++) {
        if (v.dbs[i].read_index > v.last_index) return bad("read_index_within_log");
      }
    }
    return 0;
  }

  int check_read_index_monotonic_in_term() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (v.jobs_head != 0 || v.jobs_tail != 0) continue;
      if (!g_shadow[p].valid) continue;
      if (static_cast<long>(v.current_term) != g_shadow[p].term) continue;
      for (int i = 0; i < v.n_dbs; i++) {
        const db_view &d = v.dbs[i];
        for (int j = 0; j < g_shadow[p].n_dbs; j++) {
          if (g_shadow[p].db_addr[j] == static_cast<long>(d.addr) && g_shadow[p].db_cookie[j] == static_cast<long>(d.cookie)) {
            if (static_cast<long>(d.read_index) < g_shadow[p].db_read_index[j]) return bad("read_index_monotonic_in_term");
            break;
          }
        }
      }
    }
    return 0;
  }

  int check_registry_size_matches() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (v.registry_size != static_cast<uint64_t>(v.n_dbs)) return bad("registry_size_matches");
    }
    return 0;
  }

  int check_active_leader_pending_consistency() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      for (int i = 0; i < v.n_dbs; i++) {
        const db_view &d = v.dbs[i];
        if (d.active_leader == 0) {
          uint64_t pending_addr = d.addr + DB_PENDING_QUEUE_OFFSET;
          if (d.pending_next != pending_addr || d.pending_prev != pending_addr) return bad("active_leader_pending_consistency");
        } else {
          uint64_t owner_db = 0;
          if (!read_u64_expr(addr_expr("((leader *)0x%llx)->db", d.active_leader), owner_db, p)) continue;
          if (owner_db != d.addr) return bad("active_leader_pending_consistency");
        }
      }
    }
    return 0;
  }

  int check_single_node_leader() {
    int leaders = 0;
    int started = 0;
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if (!v.started) continue;
      started++;
      if (server_count() == 1) {
        if (v.raft_state != RAFT_LEADER_STATE || v.config_n != 1) return bad("single_node_leader");
      } else {
        if (v.config_n != 3) return bad("multi_server_config");
        if (v.raft_state == RAFT_LEADER_STATE) leaders++;
      }
    }
    if (server_count() > 1 && started > 0 && leaders != 1) return bad("multi_server_single_leader");
    return 0;
  }

  int check_mock_job_queue_consistency() {
    for (int p = 0; p < server_count(); p++) {
      node_view v;
      if (!load_node_view(v, p)) continue;
      if ((v.jobs_head == 0) != (v.jobs_tail == 0)) return bad("mock_job_queue_consistency");
      if (v.idle_initialized && v.jobs_head != 0 && !v.idle_running) return bad("mock_job_queue_consistency");
    }
    return 0;
  }

  int check_null_wire_type() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_null_type_error", p, &ok);
      if (ok && value != 0) return bad("null_wire_type");
    }
    return 0;
  }

  int check_query_partial_error() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_query_partial_error", p, &ok);
      if (ok && value != 0) return bad("query_partial_error");
    }
    return 0;
  }

  int check_wal_out_of_order_write() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_wal_out_of_order_write", p, &ok);
      if (ok && value != 0) return bad("wal_out_of_order_write");
    }
    return 0;
  }

  int check_failed_exec_txn_write() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_failed_exec_txn_write", p, &ok);
      if (ok && value != 0) return bad("failed_exec_txn_write");
    }
    return 0;
  }

  int check_close_shm_lock() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_last_close_lock", p, &ok);
      if (ok && value != 0) return bad("close_shm_lock");
    }
    return 0;
  }


  int check_fsm_apply_error() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_fsm_apply_error", p, &ok);
      if (ok && value != 0) return bad("fsm_apply_error");
    }
    return 0;
  }

  int check_follower_apply_uncommitted() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_follower_apply_uncommitted", p, &ok);
      if (ok && value != 0) return bad("follower_apply_uncommitted");
    }
    return 0;
  }

  int check_raft_append_gap() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_raft_append_gap", p, &ok);
      if (ok && value != 0) return bad("raft_append_gap");
    }
    return 0;
  }

  int check_raft_term_regression() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_raft_term_regression", p, &ok);
      if (ok && value != 0) return bad("raft_term_regression");
    }
    return 0;
  }

  int check_duplicate_apply() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_duplicate_apply", p, &ok);
      if (ok && value != 0) return bad("duplicate_apply");
    }
    return 0;
  }

  int check_raft_log_conflict() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_raft_log_conflict", p, &ok);
      if (ok && value != 0) return bad("raft_log_conflict");
    }
    return 0;
  }

  int check_raft_leader_conflict() {
    for (int p = 0; p < server_count(); p++) {
      bool ok = false;
      long value = eval<long>("detsim_oracle_raft_leader_conflict", p, &ok);
      if (ok && value != 0) return bad("raft_leader_conflict");
    }
    return 0;
  }

  int check() {
    int result = 0;
    result |= check_raft_index_ordering();
    result |= check_term_monotonic();
    result |= check_commit_index_monotonic();
    result |= check_last_applied_monotonic();
    result |= check_read_index_within_log();
    result |= check_read_index_monotonic_in_term();
    result |= check_registry_size_matches();
    result |= check_active_leader_pending_consistency();
    result |= check_single_node_leader();
    result |= check_mock_job_queue_consistency();
    result |= check_null_wire_type();
    result |= check_query_partial_error();
    result |= check_wal_out_of_order_write();
    result |= check_failed_exec_txn_write();
    result |= check_close_shm_lock();
    result |= check_raft_log_conflict();
    result |= check_duplicate_apply();
    result |= check_raft_term_regression();
    result |= check_raft_append_gap();
    result |= check_follower_apply_uncommitted();
    result |= check_fsm_apply_error();
    result |= check_raft_leader_conflict();
    if (result == 0) for (int p = 0; p < server_count(); p++) update_shadow(p);
    return result;
  }
}
