# DFG_cleaner
Re writing dfg but writing it my own and with my thought process


# How to run 

```bash
# Download repo
git clone https://github.com/SaiRajeshRamaraju/DFG_cleaner
# Download submodules
git submodule update --init --recursive
```

## Future Work

- **Live end-to-end smoke test (CTest):** Add an in-repo integration test spawning `dfg-head-server` and multiple `dfg-chunk-server` instances (with `replication_factor > 1`) covering:
  - `dfg-client` CLI binary and `config/*.json` loading end-to-end
  - multi-chunk-server replication and `dfg-head-server` `splice()`/`tee()` fan-out (including replica disconnect/repair)
  - `GET_SERVER_CONFIG`, `LIST_FILES`, `GET_METADATA`, deduplication/waiting aliases, and `DELETE_FILE`
- **Containerized smoke test:** Add a `Dockerfile` and `docker-compose.yml` (plus smoke script) to run the full multi-container flow reproducibly in Docker/CI.




