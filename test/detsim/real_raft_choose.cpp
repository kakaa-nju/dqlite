/*
 * Targeted syscall fault/timing/entropy choosers for real-Raft dqlite
 * campaigns under DetSim-phase12.
 *
 * Choice 0 always keeps DetSim's default model (return nullptr) except for
 * gettimeofday/getrandom where choice 0 is the baseline/pattern 0.
 */

#include "net/emu.h"

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <sys/time.h>

static struct timeval tv_add_ms(struct timeval tv, long ms) {
  long sec = tv.tv_sec;
  long usec = tv.tv_usec + ms * 1000L;
  sec += usec / 1000000L;
  usec %= 1000000L;
  if (usec < 0) {
    usec += 1000000L;
    sec -= 1;
  }
  return {sec, usec};
}

static choose_out *make_errno(int err) {
  choose_out *out = new choose_out();
  out->rval = -err;
  return out;
}

extern "C" {

/* 3 tiers: 0 = default, 1 = +105 ms past heartbeat, 2 = +350 ms past election */
choose_out *choose_gettimeofday(int pid, int choice, const choose_in &in) {
  (void)pid;
  if (choice == 0) return nullptr;
  long delta_ms = (choice == 1) ? 105L : 350L;
  struct timeval tv = tv_add_ms(in.gettimeofday_now, delta_ms);
  choose_out *out = new choose_out();
  auto *p = static_cast<struct timeval *>(std::malloc(sizeof(tv)));
  std::memcpy(p, &tv, sizeof(tv));
  out->args[0] = p;
  out->len[0] = static_cast<int>(sizeof(tv));
  out->rval = 0;
  return out;
}

/* 3 deterministic entropy patterns: 0 = 0x00, 1 = 0xff, 2 = node-indexed */
choose_out *choose_getrandom(int pid, int choice, const choose_in &in) {
  (void)pid;
  size_t len = static_cast<size_t>(in.args[1]);
  if (len == 0 || len > 4096) return nullptr;
  choose_out *out = new choose_out();
  auto *buf = static_cast<uint8_t *>(std::malloc(len));
  if (buf == nullptr) {
    delete out;
    return nullptr;
  }
  uint8_t pat = 0;
  if (choice == 0) {
    pat = 0x00;
  } else if (choice == 1) {
    pat = 0xff;
  } else {
    pat = static_cast<uint8_t>((in.node * 53 + 17) & 0xff);
  }
  std::memset(buf, pat, len);
  out->args[0] = buf;
  out->len[0] = static_cast<int>(len);
  out->rval = static_cast<int>(len);
  return out;
}

choose_out *choose_write(int pid, int choice, const choose_in &in) {
  (void)pid;
  (void)in;
  if (choice == 1) return make_errno(EIO);
  if (choice == 2) return make_errno(ENOSPC);
  return nullptr;
}

choose_out *choose_pwrite64(int pid, int choice, const choose_in &in) {
  (void)pid;
  (void)in;
  if (choice == 1) return make_errno(EIO);
  if (choice == 2) return make_errno(ENOSPC);
  return nullptr;
}

choose_out *choose_fsync(int pid, int choice, const choose_in &in) {
  (void)pid;
  (void)in;
  if (choice == 1) return make_errno(EIO);
  return nullptr;
}

choose_out *choose_ftruncate(int pid, int choice, const choose_in &in) {
  (void)pid;
  (void)in;
  if (choice == 1) return make_errno(EIO);
  return nullptr;
}

choose_out *choose_read(int pid, int choice, const choose_in &in) {
  (void)pid;
  if (choice == 1) return make_errno(EIO);
  if (choice == 2) {
    /* Short read / EOF for testing partial TCP framing. */
    (void)in;
    choose_out *out = new choose_out();
    out->rval = 0;
    return out;
  }
  return nullptr;
}

} // extern "C"
