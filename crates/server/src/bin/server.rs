//! Backwards-compatible `server` binary entrypoint delegating to `bonsaigrid`.

fn main() -> std::io::Result<()> {
    server::bootstrap::main()
}
