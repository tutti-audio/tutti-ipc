# tutti-ipc-workgroup

macOS workgroups between a parent and a child process.

macOS schedules the threads that work on one audio buffer together when they are in the same
workgroup. A thread that works for a buffer and is in none may run late, however little it has to do.

The threads of a process join the workgroup of the audio device it plays on. That workgroup belongs to
the process: a child that asks the same device gets another one. So the parent takes its device's
workgroup and sends the child its name, which is a string. The child opens it, and each of its threads
that works for a buffer joins.

## Examples

In the parent, which plays on `device`:

```rust,no_run
use tutti_ipc_workgroup::Workgroup;

# fn example(device: u32, send: impl Fn(&str)) -> std::io::Result<()> {
let workgroup = Workgroup::of_device(device)?;
send(workgroup.name()?);
# Ok(())
# }
```

In the child, on the thread that works for each buffer:

```rust,no_run
use tutti_ipc_workgroup::Workgroup;

# fn example(name: &str) -> std::io::Result<()> {
let workgroup = Workgroup::open(name)?;
let joined = workgroup.join()?;
// ... work for buffers ...
drop(joined);
# Ok(())
# }
```

## Which threads

Only threads whose work for a buffer the audio device's thread waits for belong in its workgroup. Give
such a thread a time constraint (`THREAD_TIME_CONSTRAINT_POLICY`) first: some versions of macOS refuse
one without.

## Other systems

The crate is empty on every system but macOS.
