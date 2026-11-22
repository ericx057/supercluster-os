// Package runtime is the wazero sandbox for untrusted adapter modules. Every
// module is treated as adversarial:
//
//   - only the "env" host module exists; WASI is banned, so guests get no
//     network, filesystem or exec
//   - linear memory is capped via WithMemoryLimitPages
//   - CPU is capped by counting function entries and cancelling the call
//   - every Invoke has a deadline
//   - guest traps map to INTERNAL_ERROR and never panic the host
//
// Host imports, module "env":
//
//	host_log(level, msg_ptr, msg_len i32)    redacted before reaching the LogSink
//	host_now_unix_nanos() i64
//	host_random_bytes(buf_ptr, buf_len i32)
//
// Required guest exports:
//
//	alloc(size i32) i32
//	free(ptr, size i32)
//	invoke(method, in_ptr, in_len, out_ptr_ptr, out_len_ptr i32) i32
//
// invoke returns 0 on success and stores the response (ptr, len) at the two out
// pointers.
package runtime
