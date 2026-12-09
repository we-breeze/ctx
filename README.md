# brz-ctx

Pass one `Context` from the request entrypoint through calls that perform I/O.
A process worker starts with `Context::process()`. Use `Context::default()`
when the caller has no request or task identity.

```rust
use brz_ctx::Context;

struct CurrentUser {
    id: u64,
}

let inbound = Context::request();
let authenticated = inbound.with_value(CurrentUser { id: 42 });
let worker = authenticated.child_task();
assert_eq!(worker.get::<CurrentUser>().map(|user| user.id), Some(42));
```

Cloning preserves task identity. Use `child_task()` for a new logical task.
Typed values are shared immutably and stay in process unless application code
explicitly exports them.
